from contextlib import contextmanager
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from urllib.request import urlopen

import grpc
import yaml
import dcomp_drive_pb2 as pb

from client.config import ClientConfig
from client.controller_client import ControllerClient
from client.service import ClientService
from client.storage_client import StorageClient

RAIZ = Path(__file__).resolve().parents[1]
FONTE = Path(os.environ.get("SD_PARTE2_FONTE", RAIZ)).resolve()
GIB = 1024 ** 3

def comando(*args, timeout=120):
    result = subprocess.run(args, cwd=RAIZ, text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"{' '.join(args)}: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout

def aguardar(consulta, aceitou, segundos=45, intervalo=0.4):
    fim = time.monotonic() + segundos
    while time.monotonic() < fim:
        try:
            resultado = consulta()
            if aceitou(resultado):
                return resultado
        except (grpc.RpcError, OSError):
            pass
        time.sleep(intervalo)
    raise TimeoutError(f"Condição não confirmada em {segundos}s")

class StorageLocal(StorageClient):
    def __init__(self, destinos, timeout):
        super().__init__(default_timeout=timeout)
        self.destinos = destinos

    def get_channel(self, target):
        return super().get_channel(self.destinos.get(target, target))

class Ambiente:
    def __init__(self, pasta, nome, nos=5, n=3, w="all", extras=0, capacidade=10 * GIB,
                 copias=2, scrub=60, verificar_leitura=True, dominios=None, lease=900):
        if not nome.startswith("sdparte2-") or not 1 <= n <= nos:
            raise ValueError("Projeto isolado inválido ou quantidade insuficiente de nós")
        self.pasta, self.nome = Path(pasta).resolve(), nome
        self.pasta.mkdir(parents=True, exist_ok=False)
        self.nos, self.n = nos, n
        self.servicos = [f"storage-{i}" for i in range(1, nos + extras + 1)]
        self.ativos = ["central", *self.servicos[:nos], "cli"]
        self.destinos, self.metricas = {}, {}
        self.alvo = ""
        self.iniciado = False
        self.config = self.pasta / "compose.yaml"
        config = yaml.safe_load((FONTE / "config.example.yaml").read_text())
        config["cluster"].update(replication_factor=n, write_quorum=w)
        config["controller"].update(max_concurrent_recoveries=copias, upload_lease_seconds=lease)
        (self.pasta / "central.yaml").write_text(yaml.safe_dump(config))
        origem = [f"{FONTE / 'src'}:/avaliado/src:ro", f"{FONTE / 'proto'}:/avaliado/proto:ro"]
        preparar = ("mkdir -p /tmp/stubs && python -m grpc_tools.protoc -I/avaliado/proto "
                    "--python_out=/tmp/stubs --grpc_python_out=/tmp/stubs /avaliado/proto/dcomp_drive.proto && ")
        base = {
            "image": os.environ.get("SD_PARTE2_IMAGEM", "dcomp-drive:dev"),
            "pull_policy": "never",
            "environment": {"PYTHONPATH": "/avaliado/src:/tmp/stubs", "PYTHONDONTWRITEBYTECODE": "1"},
            "entrypoint": ["sh", "-ec"],
        }
        def portas(*numeros):
            return [{"target": numero, "host_ip": "127.0.0.1"} for numero in numeros]

        def servico(modulo, volumes, ambiente, *numeros):
            return {**base, "command": [preparar + f"exec python -m {modulo}"], "volumes": [*origem, *volumes],
                    "environment": {**base["environment"], **ambiente}, "ports": portas(*numeros)}

        central = {"DCOMP_CONFIG": "/avaliado/central.yaml"}
        servicos = {"central": servico("central", ["central:/data", f"{self.pasta / 'central.yaml'}:/avaliado/central.yaml:ro"], central, 50051)}
        uuid_fixos = os.environ.get("SD_PARTE2_UUID_FIXOS") == "1"
        for indice, no in enumerate(self.servicos, 1):
            maquina, disco = (dominios or {}).get(no, (f"maquina-{indice}", f"disco-{indice}"))
            node_id = f"00000000-0000-4000-8000-{indice:012x}" if uuid_fixos else f"no-{indice:02}"
            variaveis = {
                "DCOMP_NODE_ID": node_id, "DCOMP_CONTROLLER_TARGET": "central:50051",
                "DCOMP_STORAGE_ADVERTISE": f"{no}:50052", "DCOMP_MACHINE_ID": maquina, "DCOMP_DISK_ID": disco,
                "DCOMP_STORAGE_CAPACITY_BYTES": str(capacidade), "DCOMP_STORAGE_SCRUB_INTERVAL_SECONDS": str(scrub),
                "DCOMP_STORAGE_VERIFY_ON_READ": str(int(verificar_leitura)),
            }
            servicos[no] = servico("storage", [f"{no}:/data"], variaveis, 50052, 9100)
        servicos["cli"] = {**base, "command": [preparar + "exec sleep infinity"],
                           "volumes": [*origem, f"{self.pasta}:/work"],
                           "environment": {**base["environment"], "DCOMP_CLIENT__CENTRAL_TARGET": "central:50051"}}
        octeto = hashlib.sha256(nome.encode()).digest()[0]
        subnet = os.environ.get("SD_PARTE2_SUBREDE", f"198.19.{octeto}.0/24")
        redes = {"default": {"ipam": {"config": [{"subnet": subnet}]}}}
        self.config.write_text(yaml.safe_dump({"name": nome, "services": servicos, "networks": redes,
                                               "volumes": {no: {} for no in ["central", *self.servicos]}}))
        self.eventos = self.pasta / "eventos.jsonl"

    def compose(self, *args, timeout=120):
        return comando("docker", "compose", "-f", str(self.config), "-p", self.nome, *args, timeout=timeout)

    def evento(self, evento, **campos):
        with self.eventos.open("a") as arquivo:
            arquivo.write(json.dumps({"unix_ns": time.time_ns(), "monotonico_ns": time.monotonic_ns(),
                                      "evento": evento, **campos}) + "\n")

    def __enter__(self):
        if comando("docker", "ps", "-aq", "--filter", f"label=com.docker.compose.project={self.nome}").strip():
            raise RuntimeError(f"Projeto já existe: {self.nome}")
        for tipo in ["volume", "network"]:
            if comando("docker", tipo, "ls", "-q", "--filter", f"label=com.docker.compose.project={self.nome}").strip():
                raise RuntimeError(f"Recurso preexistente com o projeto {self.nome}")
        self.iniciado = True
        try:
            self.compose("up", "-d", "--no-build", *self.ativos)
            self.alvo = self.compose("port", "central", "50051").strip()
            for no in self.servicos[:self.nos]:
                self.mapear(no)
            with grpc.insecure_channel(self.alvo) as canal:
                grpc.channel_ready_future(canal).result(timeout=20)
            with self.cliente() as cliente:
                self.aguardar_nos(cliente.controller, self.nos)
        except BaseException:
            self.__exit__(None, None, None)
            raise
        return self

    def mapear(self, no):
        self.destinos[f"{no}:50052"] = self.compose("port", no, "50052").strip()
        self.metricas[no] = self.compose("port", no, "9100").strip()

    def iniciar_central(self):
        self.compose("start", "central")
        self.alvo = self.compose("port", "central", "50051").strip()

    def adicionar(self, no):
        self.compose("up", "-d", "--no-build", no)
        self.ativos.append(no)
        self.mapear(no)

    @contextmanager
    def cliente(self, timeout=10):
        config = ClientConfig(central_target=self.alvo, upload_rpc_deadline_seconds=timeout)
        cliente = ClientService(config, ControllerClient(self.alvo, default_timeout=timeout), StorageLocal(self.destinos, timeout))
        try:
            yield cliente
        finally:
            cliente.close()

    def aguardar_nos(self, controller, quantidade):
        return aguardar(controller.get_status, lambda status: sum(no.state == pb.NODE_ALIVE for no in status.nodes) == quantidade)

    def prometheus(self, no):
        with urlopen(f"http://{self.metricas[no]}/metrics", timeout=2) as resposta:
            return resposta.read().decode()

    def __exit__(self, *erro):
        if not self.iniciado:
            return
        try:
            for no in self.ativos:
                with gzip.open(self.pasta / f"{no}.log.gz", "wt") as arquivo:
                    arquivo.write(self.compose("logs", "--no-color", "--no-log-prefix", "--timestamps", no))
        finally:
            self.compose("down", "--volumes", "--timeout", "2")

def verificar_disco(pasta, pico_bytes):
    livre = shutil.disk_usage(pasta).free
    if livre < pico_bytes * 1.25 + 5 * GIB:
        raise RuntimeError(f"Espaço insuficiente: {livre} bytes livres para pico de {pico_bytes} bytes")
    return livre
