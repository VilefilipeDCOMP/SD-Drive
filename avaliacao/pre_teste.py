import json
import os
import platform
import shutil
import socket
import struct
import subprocess
import sys
from threading import Thread
import time
import uuid

from ambiente import Ambiente, FONTE, RAIZ, comando, verificar_disco
from funcionais import salvar

def memoria_disponivel():
    for linha in open("/proc/meminfo"):
        if linha.startswith("MemAvailable:"):
            return int(linha.split()[1]) * 1024
    raise RuntimeError("MemAvailable indisponível")

def suporte(raiz):
    docker = comando("docker", "info", "--format", "{{json .}}")
    dados = json.loads(docker)
    referencia = "HEAD" if FONTE == RAIZ else os.environ.get("SD_PARTE2_REVISAO", "parte2-inicial^{}")
    return {"host": platform.platform(), "cpus_logicas": os.cpu_count(), "memoria_disponivel_bytes": memoria_disponivel(),
            "commit": comando("git", "rev-parse", referencia).strip(),
            "tag_inicial": comando("git", "rev-parse", "parte2-inicial^{}").strip(),
            "disco_livre_bytes": shutil.disk_usage(raiz).free, "docker_raiz": dados["DockerRootDir"],
            "docker_driver": dados["Driver"], "docker_versao": dados["ServerVersion"],
            "compose_versao": comando("docker", "compose", "version").strip(),
            "imagem": comando("docker", "image", "inspect", os.environ.get("SD_PARTE2_IMAGEM", "dcomp-drive:dev"),
                              "--format", "{{.Id}}").strip(),
            "python_gerador": platform.python_version()}

def tcp_local(numero_bytes):
    prefixo = struct.pack("!Q", numero_bytes)
    with socket.socket() as servidor:
        servidor.bind(("127.0.0.1", 0))
        servidor.listen()
        def receber():
            conexao, _ = servidor.accept()
            with conexao:
                while conexao.recv(128 * 1024):
                    pass
                conexao.sendall(prefixo)
        thread = Thread(target=receber)
        thread.start()
        with socket.create_connection(servidor.getsockname(), timeout=10) as cliente:
            bloco = bytes(1024 * 1024)
            inicio = time.monotonic()
            for _ in range(numero_bytes // len(bloco)):
                cliente.sendall(bloco)
            cliente.shutdown(socket.SHUT_WR)
            assert cliente.recv(len(prefixo)) == prefixo
            segundos = time.monotonic() - inicio
        thread.join()
    return {"bytes": numero_bytes, "segundos": segundos, "MB_s": numero_bytes / segundos / 1e6, "trajeto": "loopback do host"}

def preparar(pasta):
    pasta.mkdir(parents=True, exist_ok=False)
    dados = suporte(pasta)
    verificar_disco(pasta, 256 * 1024 ** 2)
    destino = pasta / "dd.tmp"
    try:
        dados["disco_dd"] = comando("bash", "-c",
            'LC_ALL=C dd if=/dev/zero of="$1" bs=4M count=64 conv=fdatasync oflag=direct 2>&1',
            "dd", str(destino), timeout=30).strip()
    except RuntimeError as erro:
        dados["disco_dd"] = str(erro)
    finally:
        destino.unlink(missing_ok=True)
    dados["tcp_local"] = [tcp_local(128 * 1024 ** 2) for _ in range(3)]
    dados["ping"] = comando("ping", "-c", "5", "127.0.0.1")
    dados["iperf3"] = shutil.which("iperf3") or "não instalado"
    dados["lsblk"] = comando("lsblk", "-e7", "-o", "NAME,SIZE,ROTA,FSTYPE,MOUNTPOINTS")
    dados["cpu"] = next(linha.strip() for linha in open("/proc/cpuinfo") if linha.startswith("model name"))
    dados["dependencias_cliente"] = subprocess.run([sys.executable, "-m", "pip", "freeze"],
                                                  text=True, capture_output=True, check=True).stdout.splitlines()
    with Ambiente(pasta / "cluster", "sdparte2-" + uuid.uuid4().hex[:12], n=2) as ambiente:
        dados["python_servidor"] = ambiente.compose("exec", "-T", "central", "python", "-V").strip()
        dados["dependencias_servidor"] = ambiente.compose("exec", "-T", "central", "python", "-m", "pip", "freeze").splitlines()
        with ambiente.cliente() as cliente:
            dados["nos"] = len(cliente.controller.get_status().nodes)
    salvar(pasta, "ambiente.json", dados)
