from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import subprocess
from threading import Barrier
import time
import uuid

import grpc
from google.protobuf.json_format import MessageToDict

import dcomp_drive_pb2 as pb
import dcomp_drive_pb2_grpc as rpc
from ambiente import Ambiente
from client.chunker import prepare_file_upload
from client.service import ClientServiceError

def salvar(pasta, nome, valor):
    (pasta / nome).write_text(json.dumps(valor, ensure_ascii=False, indent=2) + "\n")

def sha(pasta):
    with Path(pasta).open("rb") as arquivo:
        return hashlib.file_digest(arquivo, "sha256").hexdigest()

def mensagem(proto):
    return MessageToDict(proto, preserving_proto_field_name=True, always_print_fields_with_no_presence=True)

def integridade(cliente, remoto, destino, esperado, chave=None):
    cliente.download_file(remoto, destino, key=chave)
    observado = sha(destino)
    destino.unlink()
    assert observado == esperado, f"SHA-256 de {remoto}: {observado} != {esperado}"
    return observado

def inventario(cliente, caminho, n, exclusoes=()):
    resultado = cliente.controller.stat(caminho)
    assert resultado.chunks, f"Arquivo sem blocos: {caminho}"
    for bloco in resultado.chunks:
        replicas = [r.node for r in bloco.replicas if r.healthy and r.node.node_id not in exclusoes]
        if len(replicas) != n or any(len({getattr(no, campo) for no in replicas}) != n
                                     for campo in ("node_id", "machine_id", "disk_id")):
            return None
    return resultado

def rejeitar(acao, *codigos):
    try:
        acao()
    except grpc.RpcError as erro:
        if codigos:
            assert erro.code() in codigos, str(erro)
        return erro.code().name
    except ClientServiceError as erro:
        if codigos:
            raise
        return f"{type(erro).__name__}: {erro}"
    raise AssertionError("Operação indevidamente aceita")

def cli(ambiente, *args):
    comando = ["docker", "compose", "-f", str(ambiente.config), "-p", ambiente.nome, "exec", "-T",
               "--user", f"{os.getuid()}:{os.getgid()}", "cli", "python", "-m", "client", *args]
    processo = subprocess.run(comando, text=True, capture_output=True, timeout=30)
    ambiente.evento("cli", argumentos=args, retorno=processo.returncode, stdout=processo.stdout, stderr=processo.stderr)
    return processo

def executar_caso(pasta, codigo, funcao, **config):
    ambiente = Ambiente(pasta / codigo, "sdparte2-" + uuid.uuid4().hex[:12], **config)
    produto = False
    try:
        with ambiente:
            produto = True
            resultado = funcao(ambiente)
        resultado = {"id": codigo, "estado": "passou", "observado": resultado}
    except (AssertionError, grpc.RpcError, ClientServiceError, RuntimeError, OSError, subprocess.SubprocessError) as erro:
        categoria = "produto" if produto and not isinstance(erro, subprocess.SubprocessError) else "infraestrutura"
        resultado = {"id": codigo, "estado": "falhou" if categoria == "produto" else "bloqueado",
                     "categoria": categoria, "observado": f"{type(erro).__name__}: {erro}"}
    salvar(ambiente.pasta, "resultado.json", resultado)
    print(codigo, resultado["estado"], flush=True)
    return resultado

def namespace(ambiente):
    origem = ambiente.pasta / "entrada.bin"
    destino = ambiente.pasta / "saida.bin"
    origem.write_bytes(b"sd-drive-testes-parte2" * 300)
    digest = sha(origem)
    try:
        for args in [("mkdir", "/origem"), ("mkdir", "/destino"), ("put", "/work/entrada.bin", "/origem/a"),
                     ("get", "/origem/a", "/work/saida.bin"), ("stat", "/origem/a"), ("ls", "/origem"),
                     ("rename", "/origem/a", "/destino/b")]:
            processo = cli(ambiente, *args)
            assert processo.returncode == 0, processo.stderr
        assert sha(destino) == digest
        with ambiente.cliente() as cliente:
            ctl = cliente.controller
            info = ctl.stat("/destino/b")
            assert info.file.plaintext_size_bytes == origem.stat().st_size
            assert info.file.created_at_unix_ms and info.file.updated_at_unix_ms
            assert info.file.plaintext_sha256.hex() == digest
            assert info.file.replication_state == pb.REPLICATION_HEALTHY
            ctl.mkdir("/destino/z")
            primeira = ctl.list_dir("/destino", page_size=1)
            assert primeira.entries[0].path == "/destino/b" and primeira.next_page_token
            segunda = ctl.list_dir("/destino", page_size=1, page_token=primeira.next_page_token)
            assert segunda.entries[0].path == "/destino/z" and not segunda.next_page_token
            ctl.rmdir("/destino/z")
            rejeitar(lambda: ctl.stat("/origem/a"), grpc.StatusCode.NOT_FOUND)
            rejeitar(lambda: ctl.rmdir("/destino"), grpc.StatusCode.FAILED_PRECONDITION)
        for args in [("delete", "/destino/b"), ("rmdir", "/destino"), ("rmdir", "/origem")]:
            processo = cli(ambiente, *args)
            assert processo.returncode == 0, processo.stderr
        assert cli(ambiente, "stat", "/destino/b").returncode != 0
        return {"sha256": digest, "metadados": mensagem(info),
                "paginacao": [mensagem(primeira), mensagem(segunda)]}
    finally:
        origem.unlink(missing_ok=True)
        destino.unlink(missing_ok=True)

def semear(ambiente, cliente, nome="/arquivo", chave=None, conteudo=b"referencia sd-drive\x00" * 3000):
    origem = ambiente.pasta / "entrada.tmp"
    origem.write_bytes(conteudo)
    try:
        digest = sha(origem)
        meta = cliente.upload_file(origem, nome, key=chave)
        assert meta.plaintext_sha256.hex() == digest
        return digest
    finally:
        origem.unlink()

def replicacao(ambiente):
    with ambiente.cliente() as cliente:
        semear(ambiente, cliente)
        info = inventario(cliente, "/arquivo", ambiente.n)
        assert info is not None
        return mensagem(info)

def dominios(ambiente):
    with ambiente.cliente() as cliente:
        codigo = rejeitar(lambda: semear(ambiente, cliente))
        rejeitar(lambda: cliente.controller.stat("/arquivo"), grpc.StatusCode.NOT_FOUND)
        return codigo

def hash_invalido(ambiente):
    dados = b"bloco"
    identificador = str(uuid.uuid4())
    header = pb.StoreBlockHeader(block_id=identificador, expected_size_bytes=len(dados),
                                 expected_storage_sha256=bytes(32), version=1)
    with ambiente.cliente() as cliente:
        erro = rejeitar(lambda: cliente.storage.store_block("storage-1:50052", header, dados),
                         grpc.StatusCode.DATA_LOSS, grpc.StatusCode.INVALID_ARGUMENT)
        stub = rpc.StorageServiceStub(cliente.storage.get_channel("storage-1:50052"))
        ausente = rejeitar(lambda: list(stub.GetBlock(pb.GetBlockRequest(block_id=identificador), timeout=5)),
                           grpc.StatusCode.NOT_FOUND)
        return {"escrita": erro, "leitura": ausente, "bloco": identificador}

def concorrencia(ambiente):
    with ambiente.cliente() as cliente:
        antigo = semear(ambiente, cliente)
    barrier = Barrier(3)
    conteudos = [b"versao-a" * 3000, b"versao-b" * 3000]
    def escrever(indice):
        arquivo = ambiente.pasta / f"escrita-{indice}.tmp"
        arquivo.write_bytes(conteudos[indice])
        try:
            with ambiente.cliente() as cliente:
                barrier.wait(timeout=10)
                try:
                    meta = cliente.upload_file(arquivo, "/arquivo", overwrite=True, expected_version=1)
                    return {"versao": meta.version, "hash": meta.plaintext_sha256.hex()}
                except (ClientServiceError, grpc.RpcError) as erro:
                    return {"rejeicao": str(erro)}
        finally:
            arquivo.unlink()

    destino = ambiente.pasta / "leitura.tmp"
    try:
        with ThreadPoolExecutor(max_workers=2) as executor, ambiente.cliente() as cliente:
            futures = [executor.submit(escrever, i) for i in range(2)]
            barrier.wait(timeout=10)
            observado = []
            for _ in range(6):
                meta = cliente.download_file("/arquivo", destino)
                digest = sha(destino)
                assert digest == meta.plaintext_sha256.hex()
                assert digest in {antigo, *(hashlib.sha256(dado).hexdigest() for dado in conteudos)}
                observado.append({"versao": meta.version, "hash": digest})
            escritas = [future.result() for future in futures]
            assert [r["versao"] for r in escritas if "versao" in r] == [2], escritas
        return {"escritas": escritas, "leituras": observado}
    finally:
        destino.unlink(missing_ok=True)

def alocar(cliente, arquivo, caminho):
    pacote = prepare_file_upload(arquivo, caminho)
    ctl = cliente.controller
    resposta = ctl.metadata_stub.AllocateUpload(
        pb.AllocateUploadRequest(operation_id=str(uuid.uuid4()), path=caminho,
                                 plaintext_size_bytes=pacote.plaintext_size_bytes,
                                 plaintext_sha256=pacote.plaintext_sha256, chunks=pacote.manifests,
                                 encryption=pb.ENCRYPTION_NONE), timeout=10)
    bloco = pacote.chunks[0]
    header = pb.StoreBlockHeader(block_id=bloco.block_id, upload_id=resposta.upload_id,
                                 expected_size_bytes=bloco.stored_size_bytes,
                                 expected_storage_sha256=bloco.storage_sha256, version=resposta.version)
    return resposta, bloco, header

def quorum(ambiente):
    fonte = ambiente.pasta / "escrita.tmp"
    fonte.write_bytes(b"quorum" * 4096)
    try:
        with ambiente.cliente() as cliente:
            rpc_meta = cliente.controller.metadata_stub
            alocacao, bloco, header = alocar(cliente, fonte, "/quorum")
            alvo = alocacao.chunks[0].targets[0].grpc_target
            recibo = cliente.storage.store_block(alvo, header, bloco.stored_bytes)
            versao = rpc_meta.CommitUpload(pb.CommitUploadRequest(upload_id=alocacao.upload_id, receipts=[recibo]), timeout=10)
            assert alocacao.write_quorum == 1
            assert versao.state == pb.FILE_COMMITTED
            assert versao.replication_state == pb.REPLICATION_UNDER_REPLICATED
            return {"alocacao": mensagem(alocacao), "versao": mensagem(versao)}
    finally:
        fonte.unlink()

def cifra(ambiente):
    chave = bytes(range(32))
    with ambiente.cliente() as cliente:
        claro = semear(ambiente, cliente, "/claro")
        cifrado = semear(ambiente, cliente, "/cifrado", chave=chave)
        assert claro == cifrado
        resposta = cliente.controller.stat("/cifrado")
        bloco = resposta.chunks[0]
        assert resposta.file.encryption == pb.ENCRYPTION_AES_256_GCM
        assert bloco.manifest.storage_sha256.hex() != cifrado
        alvo = bloco.replicas[0].node.grpc_target
        cabecalho, dados = cliente.storage.get_block(alvo, bloco.manifest.block_id)
        assert hashlib.sha256(dados).digest() == cabecalho.storage_sha256 == bloco.manifest.storage_sha256
        assert len(dados) == bloco.manifest.stored_size_bytes > resposta.file.plaintext_size_bytes
        destino = ambiente.pasta / "saida.tmp"
        assert integridade(cliente, "/cifrado", destino, cifrado, chave) == cifrado
        ausente = rejeitar(lambda: cliente.download_file("/cifrado", destino))
        incorreta = rejeitar(lambda: cliente.download_file("/cifrado", destino, key=bytes(32)))
        assert not destino.exists()
        return {"hash_claro": claro, "hash_armazenado": hashlib.sha256(dados).hexdigest(),
                "tamanho_armazenado": len(dados),
                "chave_ausente": ausente, "chave_incorreta": incorreta}

def lease_expirado(ambiente):
    fonte = ambiente.pasta / "lease.tmp"
    fonte.write_bytes(b"teste de expiracao de lease")
    try:
        with ambiente.cliente() as cliente:
            primeira, _, _ = alocar(cliente, fonte, "/lease")
            rejeitar(lambda: alocar(cliente, fonte, "/lease"), grpc.StatusCode.ABORTED)
            time.sleep(max(0, primeira.lease_expires_at_unix_ms / 1000 - time.time()) + 0.2)
            segunda, _, _ = alocar(cliente, fonte, "/lease")
            assert primeira.upload_id != segunda.upload_id
            erro = rejeitar(lambda: cliente.controller.commit_upload(primeira.upload_id, []), grpc.StatusCode.ABORTED)
            cliente.controller.abort_upload(segunda.upload_id)
            rejeitar(lambda: cliente.controller.stat("/lease"), grpc.StatusCode.NOT_FOUND)
            return {"upload_expirado": primeira.upload_id, "upload_novo": segunda.upload_id, "commit_antigo": erro}
    finally:
        fonte.unlink()

def visibilidade(ambiente):
    with ambiente.cliente() as cliente:
        semear(ambiente, cliente)
        status = cliente.controller.get_status()
        assert len(status.nodes) == ambiente.nos
        assert status.healthy_files == 1
        assert all(no.state == pb.NODE_ALIVE and no.total_bytes and no.available_bytes for no in status.nodes)
        metricas = ambiente.prometheus("storage-1")
        (ambiente.pasta / "storage-1.prom").write_text(metricas)
        assert "dcomp_storage_store_total" in metricas
        return mensagem(status)

def espaco(ambiente):
    with ambiente.cliente() as cliente:
        digest = semear(ambiente, cliente, "/abaixo", conteudo=b"a" * 82_000)
        assert inventario(cliente, "/abaixo", ambiente.n)
        excesso = rejeitar(lambda: semear(ambiente, cliente, "/acima", conteudo=b"b" * 91_000))
        rejeitar(lambda: cliente.controller.stat("/acima"), grpc.StatusCode.NOT_FOUND)
        return {"abaixo_sha256": digest, "acima": excesso, "status": mensagem(cliente.controller.get_status())}

def bateria(pasta, grupos=()):
    pasta.mkdir(parents=True, exist_ok=True)
    casos = [("F01-F02", namespace, {}), ("F04-hash", hash_invalido, {}), ("F08-cas", concorrencia, {}),
             ("F08-quorum", quorum, {"w": 1}), ("F09", cifra, {}), ("F11-F12", visibilidade, {}),
             ("F07-espaco", espaco, {"capacidade": 100_000}),
             ("F03-dominios", dominios, {"dominios": {f"storage-{i}": (f"m{i % 2}", f"d{i}") for i in range(1, 6)}}),
             ("F03-disco", dominios, {"dominios": {f"storage-{i}": (f"m{i}", f"d{i % 2}") for i in range(1, 6)}}),
             ("F08-lease", lease_expirado, {"lease": 4})]
    casos.extend((f"F03-n{n}", replicacao, {"n": n}) for n in range(1, 5))
    return [executar_caso(pasta, codigo, funcao, **config) for codigo, funcao, config in casos
            if not grupos or codigo in grupos]
