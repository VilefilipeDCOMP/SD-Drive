import hashlib
import time
from threading import Event, Thread
import uuid

import grpc

import dcomp_drive_pb2 as pb
import dcomp_drive_pb2_grpc as rpc
from ambiente import aguardar, comando
from client.service import ClientServiceError
from funcionais import alocar, executar_caso, integridade, inventario, mensagem, rejeitar, semear, sha

def alvo_do_bloco(cliente, caminho):
    bloco = cliente.controller.stat(caminho).chunks[0]
    return bloco.manifest.block_id, bloco.replicas[0].node

def isolar(ambiente, servico, tipo):
    ambiente.evento("falha_injetada", servico=servico, tipo=tipo)
    if tipo == "queda":
        ambiente.compose("kill", "-s", "SIGKILL", servico)
    elif tipo == "particao":
        container = ambiente.compose("ps", "-q", servico).strip()
        comando("docker", "network", "disconnect", ambiente.nome + "_default", container)
    elif tipo == "lento":
        ambiente.compose("pause", servico)
    ambiente.evento("falha_confirmada", servico=servico, tipo=tipo)

def estados(cliente):
    status = cliente.controller.get_status(timeout=2)
    return status, {no.node.node_id: no.state for no in status.nodes}

def confirmar_recuperacao(ambiente, cliente, caminhos, excluidos, segundos=65, esperar_dead=True, intervalo=0.4):
    inicio = time.monotonic()
    historico = {"minimo": ambiente.n, "primeiro_deficit_s": None, "primeiro_dead_s": None, "restaurado_s": None}
    def observar():
        status, nos = estados(cliente)
        dif = time.monotonic() - inicio
        dead = all(nos.get(no) == pb.NODE_DEAD for no in excluidos)
        if dead and excluidos and historico["primeiro_dead_s"] is None:
            historico["primeiro_dead_s"] = dif
            ambiente.evento("nodes_dead", nos=list(excluidos))
        menor = ambiente.n
        for caminho in caminhos:
            meta = cliente.controller.stat(caminho, timeout=4)
            for bloco in meta.chunks:
                menor = min(menor, sum(r.healthy and r.node.node_id not in excluidos for r in bloco.replicas))
        historico["minimo"] = min(historico["minimo"], menor)
        if menor < ambiente.n and historico["primeiro_deficit_s"] is None:
            historico["primeiro_deficit_s"] = dif
        ambiente.evento("estado_replicas", minimo=menor, estados=nos, jobs=status.running_recovery_jobs)
        if menor == ambiente.n and historico["restaurado_s"] is None:
            assert all(inventario(cliente, caminho, ambiente.n, excluidos) for caminho in caminhos)
            historico["restaurado_s"] = dif
            ambiente.evento("restaurado", minimo=menor)
        return menor == ambiente.n and (dead or not esperar_dead)

    try:
        aguardar(observar, bool, segundos, intervalo)
    finally:
        ambiente.evento("resumo_recuperacao", **historico)
    return historico

def carga_de_falha(ambiente, caminho, digest, parar, resultados):
    with ambiente.cliente(timeout=3) as cliente:
        pasta = ambiente.pasta
        origem = pasta / "carga.tmp"
        origem.write_bytes(b"sd-drive-falha" * 2048)
        hash_escritas = sha(origem)
        contador = 0
        try:
            while not parar.is_set():
                for operacao in ("get", "put"):
                    remoto = caminho if operacao == "get" else f"/carga-{contador}"
                    inicio = time.monotonic_ns()
                    try:
                        if operacao == "get":
                            integridade(cliente, remoto, pasta / "carga-get.tmp", digest)
                        else:
                            cliente.upload_file(origem, remoto)
                            resultados[remoto] = hash_escritas
                        ambiente.evento("carga_falha", operacao=operacao, caminho=remoto, ok=True,
                                        latencia_ms=(time.monotonic_ns() - inicio) / 1e6)
                    except (ClientServiceError, grpc.RpcError) as erro:
                        ambiente.evento("carga_falha", operacao=operacao, caminho=remoto, ok=False, erro=str(erro),
                                        latencia_ms=(time.monotonic_ns() - inicio) / 1e6)
                    except AssertionError as erro:
                        resultados["erro_integridade"] = str(erro)
                        return
                contador += 1
                parar.wait(0.8)
        finally:
            origem.unlink()

def queda(ambiente, quantidade=1, tipo="queda"):
    with ambiente.cliente(timeout=5) as cliente:
        digest = semear(ambiente, cliente)
        bloco = cliente.controller.stat("/arquivo").chunks[0]
        alvos = [(r.node.grpc_target.split(":")[0], r.node.node_id) for r in bloco.replicas[:quantidade]]
        escreveram = {}
        parar = Event()
        thread = Thread(target=carga_de_falha, args=(ambiente, "/arquivo", digest, parar, escreveram))
        thread.start()
        time.sleep(0.9)
        try:
            for servico, _ in alvos:
                isolar(ambiente, servico, tipo)
            historico = confirmar_recuperacao(ambiente, cliente, ["/arquivo"], [no for _, no in alvos])
        finally:
            parar.set()
            thread.join()
            if tipo == "lento":
                for servico, _ in alvos:
                    ambiente.compose("unpause", servico)
        assert "erro_integridade" not in escreveram, escreveram
        for caminho, esperado in {"/arquivo": digest, **escreveram}.items():
            integridade(cliente, caminho, ambiente.pasta / "checagem.tmp", esperado)
        return {"hashes": {"/arquivo": digest, **escreveram}, "janela": historico,
                "replicas": mensagem(cliente.controller.stat("/arquivo"))}

def corromper(ambiente, somente_scrub=False, todas=False):
    with ambiente.cliente(timeout=5) as cliente:
        digest = semear(ambiente, cliente)
        info = cliente.controller.stat("/arquivo").chunks[0]
        bloco = info.manifest.block_id
        replicas = info.replicas if todas else [info.replicas[0]]
        for replica in replicas:
            no = replica.node
            servico = no.grpc_target.split(":")[0]
            ambiente.evento("corrupcao_injetada", bloco=bloco, no=no.node_id)
            saida = ambiente.compose("exec", "-T", servico, "python", "-m", "storage.corrupt_tool",
                                      "--block-id", bloco, "--mode", "truncate")
            ambiente.evento("corrupcao_confirmada", saida=saida)
        destino = ambiente.pasta / "checagem.tmp"
        if todas:
            erro = rejeitar(lambda: cliente.download_file("/arquivo", destino))
            assert not destino.exists()
            return {"corrompidas": len(replicas), "rejeicao": erro, "hash_referencia": digest}
        if not somente_scrub:
            stub = rpc.StorageServiceStub(cliente.storage.get_channel(info.replicas[0].node.grpc_target))
            rejeitar(lambda: list(stub.GetBlock(pb.GetBlockRequest(block_id=bloco), timeout=5)), grpc.StatusCode.DATA_LOSS)
            integridade(cliente, "/arquivo", destino, digest)
        else:
            aguardar(lambda: ambiente.prometheus(servico), lambda metrica: any(
                linha.startswith('dcomp_storage_corruption_detected_total{source="scrub"} ')
                and float(linha.rsplit(" ", 1)[1]) > 0 for linha in metrica.splitlines()), 30)
            ambiente.evento("corrupcao_detectada_por_scrub", bloco=bloco, no=replicas[0].node.node_id)
        estado = confirmar_recuperacao(ambiente, cliente, ["/arquivo"], [replicas[0].node.node_id],
                                       esperar_dead=False)
        integridade(cliente, "/arquivo", destino, digest)
        return {"sha256": digest, "estado": estado, "bloco": bloco,
                "replicas": mensagem(cliente.controller.stat("/arquivo"))}

def novo_e_retorno(ambiente):
    with ambiente.cliente() as cliente:
        digest = semear(ambiente, cliente)
        bloco, alvo = alvo_do_bloco(cliente, "/arquivo")
        servico = alvo.grpc_target.split(":")[0]
        estado = cliente.controller.get_status()
        boot_anterior = ambiente.compose("logs", "--no-log-prefix", servico)
        ambiente.evento("entrada_solicitada", no="storage-6")
        ambiente.adicionar("storage-6")
        ambiente.aguardar_nos(cliente.controller, 6)
        ambiente.evento("entrada_confirmada", no="storage-6")
        registro = b"obsoleto na reconciliacao"
        obsoleto = str(uuid.uuid4())
        header = pb.StoreBlockHeader(block_id=obsoleto, expected_size_bytes=len(registro),
                                     expected_storage_sha256=hashlib.sha256(registro).digest(), version=1)
        cliente.storage.store_block(alvo.grpc_target, header, registro)
        ambiente.compose("restart", "--timeout", "2", servico)
        def apos_retorno():
            logs = ambiente.compose("logs", "--no-log-prefix", servico)
            return logs[len(boot_anterior):]

        logs = aguardar(apos_retorno, lambda logs: "storage.obsolete_block_deleted" in logs and obsoleto in logs)
        inventario_local = ambiente.compose("exec", "-T", servico, "python", "-m", "storage.corrupt_tool", "--list")
        assert bloco in inventario_local and obsoleto not in inventario_local
        assert inventario(cliente, "/arquivo", ambiente.n)
        integridade(cliente, "/arquivo", ambiente.pasta / "checagem.tmp", digest)
        return {"antes": mensagem(estado), "depois": mensagem(cliente.controller.get_status()),
                "bloco_mantido": bloco, "bloco_obsoleto": obsoleto, "logs_retorno": logs}

def drain(ambiente):
    with ambiente.cliente() as cliente:
        digest = semear(ambiente, cliente)
        bloco, alvo = alvo_do_bloco(cliente, "/arquivo")
        servico = alvo.grpc_target.split(":")[0]
        pedido = cliente.controller.drain_node(alvo.node_id)
        ambiente.evento("drain_solicitado", node_id=alvo.node_id, job=pedido.job_id)
        aguardar(lambda: inventario(cliente, "/arquivo", ambiente.n, [alvo.node_id]), bool, 25)
        aguardar(lambda: ambiente.compose("exec", "-T", servico, "python", "-m", "storage.corrupt_tool", "--list"),
                 lambda listagem: bloco not in listagem, 70)
        ambiente.evento("drain_limpeza_confirmada", node_id=alvo.node_id, bloco=bloco)
        isolar(ambiente, servico, "queda")
        integridade(cliente, "/arquivo", ambiente.pasta / "checagem.tmp", digest)
        return {"job": pedido.job_id, "hash": digest, "replicas": mensagem(cliente.controller.stat("/arquivo"))}

def reiniciar_central(ambiente):
    with ambiente.cliente(timeout=5) as cliente:
        cliente.controller.mkdir("/persistido")
        digest = semear(ambiente, cliente, "/persistido/arquivo")
        antes = cliente.controller.stat("/persistido/arquivo").file
        try:
            isolar(ambiente, "central", "queda")
            ausente = rejeitar(lambda: cliente.controller.get_status(timeout=1),
                               grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)
        finally:
            ambiente.iniciar_central()
        porta_anterior = cliente.config.central_target
    with ambiente.cliente(timeout=5) as cliente:
        recuperado = aguardar(lambda: cliente.controller.stat("/persistido/arquivo", timeout=2),
                               lambda r: r.file.file_id == antes.file_id)
        ambiente.evento("central_responde", versao=recuperado.file.version)
        ambiente.aguardar_nos(cliente.controller, ambiente.nos)
        assert cliente.controller.list_dir("/persistido").entries[0].path == "/persistido/arquivo"
        assert recuperado.file.version == antes.version
        integridade(cliente, "/persistido/arquivo", ambiente.pasta / "checagem.tmp", digest)
        return {"erro_durante_queda": ausente, "sha256": digest, "versao": mensagem(recuperado.file),
                "porta_antes": porta_anterior, "porta_depois": ambiente.alvo}

def interromper_escrita(ambiente):
    fonte = ambiente.pasta / "escrita.tmp"
    fonte.write_bytes(b"stream parcial" * 20_000)
    try:
        with ambiente.cliente() as cliente:
            digest = semear(ambiente, cliente, "/intacto")
            alocacao, bloco, header = alocar(cliente, fonte, "/interrompido")
            no = alocacao.chunks[0].targets[0]
            iniciado, finalizar = Event(), Event()
            def frames():
                yield pb.StoreBlockFrame(header=header)
                yield pb.StoreBlockFrame(data=bloco.stored_bytes[:4096])
                iniciado.set()
                finalizar.wait(15)

            stub = rpc.StorageServiceStub(cliente.storage.get_channel(no.grpc_target))
            futuro = stub.StoreBlock.future(frames(), timeout=18)
            try:
                assert iniciado.wait(8), "stream não iniciou"
                time.sleep(0.3)
                isolar(ambiente, no.grpc_target.split(":")[0], "queda")
                erro = rejeitar(futuro.result, grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED)
            finally:
                finalizar.set()
            cliente.controller.abort_upload(alocacao.upload_id)
            ausente = rejeitar(lambda: cliente.controller.stat("/interrompido"), grpc.StatusCode.NOT_FOUND)
            integridade(cliente, "/intacto", ambiente.pasta / "checagem.tmp", digest)
            return {"recebimento": erro, "consulta": ausente, "hash_arquivo_intacto": digest, "bloco": bloco.block_id}
    finally:
        fonte.unlink()

def erro_disco(ambiente):
    with ambiente.cliente() as cliente:
        digest = semear(ambiente, cliente)
        servico = "storage-1"
        ambiente.compose("exec", "-T", servico, "chmod", "0555", "/data/blocks/.tmp")
        ambiente.evento("erro_disco_injetado", no=servico, modo="diretorio sem escrita")
        try:
            caminho = ambiente.pasta / "io.tmp"
            caminho.write_bytes(b"teste de escrita" * 16_000)
            try:
                alocacao, bloco, header = alocar(cliente, caminho, "/erro-io")
                no = next(no for no in alocacao.chunks[0].targets if no.grpc_target.startswith(servico))
                erro = rejeitar(lambda: cliente.storage.store_block(no.grpc_target, header, bloco.stored_bytes),
                                 grpc.StatusCode.INTERNAL, grpc.StatusCode.UNAVAILABLE)
                cliente.controller.abort_upload(alocacao.upload_id)
                rejeitar(lambda: cliente.controller.stat("/erro-io"), grpc.StatusCode.NOT_FOUND)
            finally:
                caminho.unlink()
        finally:
            ambiente.compose("exec", "-T", servico, "chmod", "0755", "/data/blocks/.tmp")
        integridade(cliente, "/arquivo", ambiente.pasta / "checagem.tmp", digest)
        return {"erro_io": erro, "sha256_preexistente": digest}

def bateria(pasta, grupos=()):
    pasta.mkdir(parents=True, exist_ok=True)
    casos = [
        ("F05-queda", queda, {}), ("F05-n-menos-1", lambda a: queda(a, 2), {}),
        ("F04-leitura", corromper, {}), ("F04-scrub", lambda a: corromper(a, somente_scrub=True), {"scrub": 5}),
        ("F04-sem-fonte", lambda a: corromper(a, todas=True), {}),
        ("F06", novo_e_retorno, {"extras": 1}), ("F07-drain", drain, {}),
        ("F07-drain-unica", drain, {"n": 1}),
        ("F10", reiniciar_central, {}), ("F13-stream", interromper_escrita, {}),
        ("F13-particao", lambda a: queda(a, tipo="particao"), {}),
        ("F13-lento", lambda a: queda(a, tipo="lento"), {}), ("F13-disco", erro_disco, {}),
    ]
    return [executar_caso(pasta, codigo, funcao, **config) for codigo, funcao, config in casos
            if not grupos or codigo in grupos]
