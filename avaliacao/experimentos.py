from concurrent.futures import ThreadPoolExecutor
import gzip
import json
import os
from random import Random
import subprocess
from threading import Event, Lock, Thread
import time
import uuid

import grpc

from ambiente import Ambiente, GIB, aguardar, comando, verificar_disco
from client.service import ClientServiceError
from falhas import confirmar_recuperacao, isolar
from funcionais import integridade, salvar, sha
from pre_teste import memoria_disponivel, suporte

MB = 1_000_000
CHAVE = bytes(range(32))
ERROS_RPC = (grpc.RpcError, ClientServiceError)

def configuracoes():
    matriz = {
        "E1": [(f"nos-{nos}", {"nos": nos, "clientes": 8}) for nos in (3, 5, 8, 12)],
        "E2": [(f"clientes-{n}", {"clientes": n}) for n in (1, 2, 4, 8, 16, 32)],
        "E3": [(f"bytes-{b}", {"bytes": b, "clientes": 1}) for b in (1_000, 100_000, MB, 10 * MB, 100 * MB, 1000 * MB)],
        "E4": [(f"arquivos-{n}", {"arquivos": n, "bytes": 1000}) for n in (1000, 10000, 100000)],
        "E5": [(f"replicas-{n}", {"n": n, "clientes": 1}) for n in (1, 2, 3, 4)],
        "E6": [("padrao", {}), ("cifrado", {"cifrado": True}), ("leitura-servidor-off", {"verificar_leitura": False})],
        "E7": [(f"volume-{g}gb", {"volume": g * 1000 * MB}) for g in (1, 5, 10)] + [
            ("volume-500mb", {"volume": 500 * MB}),
            ("nos-8", {"volume": 1000 * MB, "nos": 8}), ("copias-1", {"volume": 1000 * MB, "copias": 1})],
        "E8": [("entrada", {"extras": 1, "clientes": 2, "bytes": MB})],
        "E9": [("queda", {"clientes": 2, "bytes": MB})],
    }
    return matriz

def entrada(arquivo, tamanho, semente):
    gerador = Random(semente)
    with arquivo.open("wb") as f:
        for acumulado in range(0, tamanho, 1024 ** 2):
            f.write(gerador.randbytes(min(1024 ** 2, tamanho - acumulado)))
    return sha(arquivo)

class Medicao:
    def __init__(self, ambiente):
        self.ambiente = ambiente
        self.parar = Event()
        self.lock = Lock()
        self.operacoes = ambiente.pasta / "operacoes.jsonl"
        self.amostra = Thread(target=self.recursos)

    def registrar(self, operacao, cliente, acao, *, fase="medicao", tamanho=0, caminho=None):
        inicio = time.monotonic_ns()
        utc = time.time_ns()
        resultado = None
        erro = None
        try:
            resultado = acao()
        except ERROS_RPC as exc:
            erro = f"{type(exc).__name__}: {exc}"
        linha = {"operacao": operacao, "cliente": cliente, "fase": fase, "inicio_ns": inicio,
                 "unix_ns": utc, "fim_ns": time.monotonic_ns(), "bytes": tamanho if erro is None else 0,
                 "caminho": caminho, "sucesso": erro is None, "erro": erro}
        with self.lock, self.operacoes.open("a") as arquivo:
            arquivo.write(json.dumps(linha) + "\n")
        return resultado

    def recursos(self):
        with gzip.open(self.ambiente.pasta / "recursos.jsonl.gz", "wt") as arquivo:
            while not self.parar.is_set():
                inicio = time.time_ns()
                try:
                    ids = self.ambiente.compose("ps", "-q", "--status", "running").split()
                    registros = comando("docker", "stats", "--no-stream", "--format", "{{json .}}",
                                         *ids, timeout=12).splitlines() if ids else []
                    estatisticas = [json.loads(linha) for linha in registros]
                    estado = {"unix_ns": inicio, "fim_unix_ns": time.time_ns(), "containers": estatisticas,
                              "memoria_host_disponivel_bytes": memoria_disponivel(),
                              "cpu_gerador_s": time.process_time()}
                except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as erro:
                    estado = {"unix_ns": inicio, "erro": str(erro)}
                arquivo.write(json.dumps(estado) + "\n")
                self.parar.wait(0.5)

    def __enter__(self):
        self.amostra.start()
        return self

    def __exit__(self, *erro):
        self.parar.set()
        self.amostra.join()

def capturar_metricas(ambiente, sufixo):
    with gzip.open(ambiente.pasta / f"metricas-{sufixo}.prom.gz", "wt") as arquivo:
        for no in ambiente.metricas.copy():
            arquivo.write(f"# {no}\n")
            try:
                arquivo.write(ambiente.prometheus(no))
            except OSError as erro:
                arquivo.write(f"# coleta indisponível: {erro}\n")

def armazenamento(ambiente):
    total = 0
    for no in ambiente.metricas:
        metrica = ambiente.prometheus(no)
        linha = next(linha for linha in metrica.splitlines() if linha.startswith("dcomp_storage_used_bytes "))
        total += int(float(linha.split()[1]))
    return total

def misturar(ambiente, medicao, origem, digest, clientes, segundos, orcamento, chave=None, falha=None, intervalo=0.15):
    inicio = time.monotonic()
    aquecimento = min(15.0, segundos / 4)
    fim = inicio + aquecimento + segundos
    parar = Event()
    tamanho = origem.stat().st_size
    saldo = [orcamento]
    confirmados = []
    janela = [None, None]

    def gravacoes():
        with medicao.lock:
            if saldo[0] < tamanho:
                return False
            saldo[0] -= tamanho
            return True

    def cliente_continuo(indice):
        destino = ambiente.pasta / f"get-{indice}.tmp"
        rodada = 0
        try:
            with ambiente.cliente(timeout=8) as cliente:
                while not parar.is_set() and (falha or time.monotonic() < fim):
                    for op in ("get", "put") if indice % 2 == 0 else ("put", "get"):
                        agora = time.monotonic()
                        if parar.is_set() or (not falha and agora >= fim):
                            return
                        fase = "aquecimento" if agora < inicio + aquecimento else "medicao"
                        remoto = "/leitura" if op == "get" else f"/gravar-{indice}-{rodada}"
                        if op == "get":
                            def ler():
                                meta = cliente.download_file(remoto, destino, key=chave)
                                assert meta.plaintext_sha256.hex() == digest
                                return meta
                            medicao.registrar(op, indice, ler, fase=fase, tamanho=tamanho, caminho=remoto)
                        elif gravacoes():
                            resultado = medicao.registrar(op, indice, lambda: cliente.upload_file(origem, remoto, key=chave),
                                                          fase=fase, tamanho=tamanho, caminho=remoto)
                            if resultado:
                                with medicao.lock:
                                    confirmados.append(remoto)
                        else:
                            ambiente.evento("limite_escritas_atingido", cliente=indice)
                            return
                    rodada += 1
                    if falha:
                        parar.wait(intervalo)
        finally:
            destino.unlink(missing_ok=True)

    with ThreadPoolExecutor(max_workers=clientes) as executor:
        futures = [executor.submit(cliente_continuo, indice) for indice in range(clientes)]
        try:
            if falha:
                time.sleep(aquecimento + segundos / 3)
                falha()
                time.sleep(segundos / 3)
            else:
                for future in futures:
                    future.result()
        finally:
            parar.set()
            for future in futures:
                future.result()
            janela[0] = int((inicio + aquecimento) * 1e9)
            janela[1] = time.monotonic_ns()
            ambiente.evento("janela_medida", inicio_ns=janela[0], fim_ns=janela[1], escritas_confirmadas=len(confirmados),
                           limite_bytes=orcamento, admitidos_bytes=orcamento - saldo[0], alvo_s=segundos)
    return {"inicio_ns": janela[0], "fim_ns": janela[1], "confirmados": confirmados,
            "bytes_admitidos": orcamento - saldo[0], "orcamento_bytes": orcamento,
            "limitado": saldo[0] < tamanho}

def ler_amostras(ambiente, medicao, origem, digest, n, chave=None):
    destino = ambiente.pasta / "verificacao.tmp"
    with ambiente.cliente(timeout=20) as cliente:
        esperado = origem.stat().st_size
        for indice in range(n):
            caminho = f"/amostra-{indice}"
            versi = medicao.registrar("put", 0, lambda: cliente.upload_file(origem, caminho, key=chave),
                                      tamanho=esperado, caminho=caminho)
            if versi is not None:
                medicao.registrar("get", 0, lambda: cliente.download_file(caminho, destino, key=chave),
                                  tamanho=esperado, caminho=caminho)
                assert destino.exists() and sha(destino) == digest
                destino.unlink()

def arquivos(ambiente, medicao, origem, quantidade, limite):
    inicio = time.monotonic()
    with ambiente.cliente(timeout=15) as cliente:
        cliente.controller.mkdir("/massa")
        inseridos = 0
        for indice in range(quantidade):
            if time.monotonic() - inicio > limite:
                return {"inseridos": inseridos, "alvo": quantidade, "limite_s": limite, "completo": False,
                        "tempo_semeadura_s": time.monotonic() - inicio}
            if medicao.registrar("semeadura", 0, lambda: cliente.upload_file(origem, f"/massa/{indice:06}"),
                                 fase="semeadura", tamanho=origem.stat().st_size) is None:
                break
            inseridos += 1
        if inseridos < quantidade:
            return {"inseridos": inseridos, "alvo": quantidade, "completo": False}
        semeadura = time.monotonic() - inicio
        def listar_tudo():
            resultado = cliente.controller.list_dir("/massa", page_size=1000)
            contagem = len(resultado.entries)
            while resultado.next_page_token:
                resultado = cliente.controller.list_dir("/massa", page_size=1000, page_token=resultado.next_page_token)
                contagem += len(resultado.entries)
            assert contagem == quantidade
            return contagem
        medicao.registrar("listar_pagina", 0, lambda: cliente.controller.list_dir("/massa", page_size=1000))
        medicao.registrar("listar_tudo", 0, listar_tudo)
        for indice in (0, quantidade // 2, quantidade - 1):
            medicao.registrar("stat", 0, lambda: cliente.controller.stat(f"/massa/{indice:06}"))
        ambiente.compose("kill", "-s", "SIGKILL", "central")
        def iniciar():
            ambiente.iniciar_central()
            with ambiente.cliente() as novo:
                return aguardar(lambda: novo.controller.stat("/massa/000000", timeout=3), lambda r: r.HasField("file"), 90)
        medicao.registrar("reinicio", 0, iniciar)
        return {"inseridos": inseridos, "completo": True, "tempo_semeadura_s": semeadura}

def escala_recuperacao(ambiente, medicao, origem, digest, volume, segundos, limite):
    tamanho = origem.stat().st_size
    caminhos = [f"/massa-{i}" for i in range(volume // tamanho)]
    inicio = time.monotonic()
    with ambiente.cliente(timeout=35) as cliente:
        for indice, nome in enumerate(caminhos):
            if time.monotonic() - inicio > limite:
                return {"completo": False, "volume_pedido": volume, "volume_inserido": indice * tamanho,
                        "limite_s": limite, "tempo_semeadura_s": time.monotonic() - inicio}
            resposta = medicao.registrar("semeadura", 0, lambda: cliente.upload_file(origem, nome),
                                         fase="semeadura", tamanho=tamanho, caminho=nome)
            if resposta is None:
                return {"completo": False, "volume_pedido": volume, "volume_inserido": indice * tamanho,
                        "erro": "Semeadura rejeitada", "tempo_semeadura_s": time.monotonic() - inicio}
        info = cliente.controller.stat(caminhos[0]).chunks[0]
        alvo = info.replicas[0].node
        byte_afetado = 0
        for nome in caminhos:
            stat = cliente.controller.stat(nome)
            for bloco in stat.chunks:
                if any(replica.node.node_id == alvo.node_id for replica in bloco.replicas):
                    byte_afetado += bloco.manifest.stored_size_bytes
        entrada_mista = ambiente.pasta / "carga.tmp"
        digest_misto = entrada(entrada_mista, MB, 81)
        cliente.upload_file(entrada_mista, "/leitura")
        recuperacao = {}
        def falha():
            isolar(ambiente, alvo.grpc_target.split(":")[0], "queda")
            recuperacao.update(confirmar_recuperacao(ambiente, cliente, caminhos, [alvo.node_id],
                                                      segundos=180, intervalo=1.5))
        try:
            janela = misturar(ambiente, medicao, entrada_mista, digest_misto, 1, segundos, 400 * MB,
                              falha=falha, intervalo=0.6)
            for nome in caminhos:
                integridade(cliente, nome, ambiente.pasta / "verificacao.tmp", digest)
            for nome in janela.pop("confirmados"):
                integridade(cliente, nome, ambiente.pasta / "verificacao.tmp", digest_misto)
        finally:
            entrada_mista.unlink()
        return {**janela, "completo": True, "volume_pedido": volume, "bytes_no_alvo": byte_afetado,
                "recuperacao": recuperacao}

def medicao_regular(ambiente, medicao, origem, digest, exp, configuracao, segundos):
    chave = CHAVE if configuracao.get("cifrado") else None
    tamanho = origem.stat().st_size
    if exp in ("E3", "E5", "E6"):
        amostras = 3 if tamanho >= 100 * MB else 8
        with ambiente.cliente(timeout=20) as cliente:
            cliente.upload_file(origem, "/aquecimento", key=chave)
            integridade(cliente, "/aquecimento", ambiente.pasta / "aquecimento.tmp", digest, chave)
        ler_amostras(ambiente, medicao, origem, digest, amostras, chave)
        return {"completo": True, "armazenamento_bytes": armazenamento(ambiente),
                "originais_planejados_bytes": (amostras + 1) * tamanho, "amostras": amostras}
    with ambiente.cliente(timeout=10) as cliente:
        cliente.upload_file(origem, "/leitura")
        ampliacao = {}
        def mudar():
            if exp == "E8":
                ambiente.evento("inicio_entrada", no="storage-6")
                ambiente.adicionar("storage-6")
                ambiente.aguardar_nos(cliente.controller, 6)
                ambiente.evento("registro_confirmado", no="storage-6")
                ampliacao["registrado"] = True
            else:
                no = cliente.controller.stat("/leitura").chunks[0].replicas[0].node
                isolar(ambiente, no.grpc_target.split(":")[0], "queda")
                ampliacao.update(confirmar_recuperacao(ambiente, cliente, ["/leitura"], [no.node_id]))
        janela = misturar(ambiente, medicao, origem, digest, configuracao.get("clientes", 1), segundos,
                          3000 * MB, chave, falha=mudar if exp in ("E8", "E9") else None)
        confirmados = janela.pop("confirmados")
        if exp == "E9":
            integridade(cliente, "/leitura", ambiente.pasta / "checagem.tmp", digest)
            for nome in confirmados:
                integridade(cliente, nome, ambiente.pasta / "checagem.tmp", digest)
        return {**janela, **ampliacao, "completo": not janela["limitado"], "escritas_confirmadas": len(confirmados)}

def rodar(pasta, exp, rotulo, repeticao, configuracao, segundos):
    numero = configuracao.get("nos", 5)
    n = configuracao.get("n", 3)
    clientes = configuracao.get("clientes", 1)
    tamanho = configuracao.get("bytes", 10 * MB)
    if exp == "E7":
        tamanho = 125 * MB
    destino = pasta / exp / rotulo / f"rodada-{repeticao}"
    if destino.exists():
        raise FileExistsError(destino)
    destino.parent.mkdir(parents=True, exist_ok=True)
    massa = configuracao.get("volume", max(3000 * MB, 4 * tamanho))
    pico = massa * (n + (exp == "E7")) + tamanho * (clientes + 1)
    capacidade = max(10 * GIB, 3 * configuracao.get("volume", 0))
    livre = memoria_disponivel()
    semente = 2411 + repeticao
    manifesto = {"experimento": exp, "nivel": rotulo, "rodada": repeticao, "semente": semente,
                 "tamanho_bytes": tamanho, "n": n, "w": n, "clientes": clientes, "nos": numero,
                 "janela_s": segundos, "memoria_disponivel_bytes": livre, "pico_disco_projetado_bytes": pico,
                 "capacidade_por_no_bytes": capacidade,
                 **configuracao}
    ambiente = None
    try:
        verificar_disco(pasta, pico)
        minimo_ram = 512 * 1024 ** 2 + numero * 45 * 1024 ** 2 + clientes * (2 * tamanho + 12 * 1024 ** 2)
        if livre < minimo_ram:
            raise MemoryError(f"Pico estimado: {minimo_ram} bytes, MemAvailable: {livre} bytes")
        ambiente = Ambiente(destino, "sdparte2-" + uuid.uuid4().hex[:12], nos=numero, n=n,
                            extras=configuracao.get("extras", 0), capacidade=capacidade, copias=configuracao.get("copias", 2),
                            verificar_leitura=configuracao.get("verificar_leitura", True))
        origem = destino / "massa.tmp"
        digest = entrada(origem, tamanho, semente)
        manifesto["sha256"] = digest
        salvar(destino, "manifesto.json", manifesto)
        try:
            with ambiente:
                capturar_metricas(ambiente, "inicio")
                with Medicao(ambiente) as medicao:
                    limite = int(os.environ.get("SD_PARTE2_LIMITE_SEMEADURA_S", "180"))
                    if exp == "E4":
                        resumo = arquivos(ambiente, medicao, origem, configuracao["arquivos"], limite)
                    elif exp == "E7":
                        resumo = escala_recuperacao(ambiente, medicao, origem, digest, configuracao["volume"], segundos, limite)
                    else:
                        resumo = medicao_regular(ambiente, medicao, origem, digest, exp, configuracao, segundos)
                capturar_metricas(ambiente, "fim")
        finally:
            origem.unlink(missing_ok=True)
        resultado = {"estado": "completo" if resumo["completo"] else "parcial", **resumo}
    except (RuntimeError, MemoryError, OSError, AssertionError, subprocess.SubprocessError, *ERROS_RPC) as erro:
        destino.mkdir(parents=True, exist_ok=True)
        categoria = "ambiente" if ambiente is None or isinstance(erro, MemoryError) else "execucao"
        resultado = {"estado": "bloqueado" if categoria == "ambiente" else "falhou", "categoria": categoria,
                     "erro": f"{type(erro).__name__}: {erro}"}
    salvar(destino, "manifesto.json", manifesto)
    salvar(destino, "resultado.json", resultado)
    print(exp, rotulo, repeticao, resultado["estado"], flush=True)
    return resultado

def executar(pasta, grupos, repeticoes, segundos):
    if repeticoes < 1 or segundos < 2:
        raise ValueError("Use pelo menos uma rodada e janela de dois segundos")
    matriz = configuracoes()
    alvos = set(grupos or matriz)
    conhecidos = set(matriz) | {f"{exp}:{rotulo}" for exp, niveis in matriz.items() for rotulo, _ in niveis}
    if alvos - conhecidos:
        raise ValueError(f"Configurações desconhecidas: {alvos - conhecidos}")
    pasta.mkdir(parents=True, exist_ok=True)
    salvar(pasta, "matriz.json", matriz)
    salvar(pasta, f"ambiente-{time.time_ns()}.json", suporte(pasta))
    niveis_pendentes = [(exp, rotulo, config) for exp, niveis in matriz.items() for rotulo, config in niveis
                        if exp in alvos or f"{exp}:{rotulo}" in alvos]
    for repeticao in range(1, repeticoes + 1):
        for exp, rotulo, config in niveis_pendentes:
            if (pasta / exp / rotulo / f"rodada-{repeticao}" / "resultado.json").exists():
                continue
            rodar(pasta, exp, rotulo, repeticao, config, segundos)
    return 0
