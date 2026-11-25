import argparse
import hashlib
import json
from pathlib import Path
from random import Random
from secrets import token_bytes
import time

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

def executar(saida):
    saida.parent.mkdir(parents=True, exist_ok=True)
    massa = Random(2411).randbytes(10_000_000)
    blocos = [memoryview(massa)[i:i + 4 * 1024 ** 2] for i in range(0, len(massa), 4 * 1024 ** 2)]
    def arquivo():
        return hashlib.sha256(massa).hexdigest()
    def checksums():
        return [hashlib.sha256(bloco).hexdigest() for bloco in blocos]
    aes = AESGCM(bytes(range(32)))
    def cifrar():
        return [aes.encrypt(token_bytes(12), bloco, None) for bloco in blocos]

    resultados = []
    for etapa, calcular in (("sha256_arquivo_completo_em_memoria", arquivo),
                           ("sha256_blocos_de_4MiB_em_memoria", checksums),
                           ("aes_gcm_blocos_de_4MiB_em_memoria", cifrar)):
        calcular()
        for repeticao in range(1, 4):
            inicio = time.monotonic_ns()
            cpu = time.process_time_ns()
            observado = calcular()
            cpu_ns = time.process_time_ns() - cpu
            duracao = time.monotonic_ns() - inicio
            hash_resultado = [hashlib.sha256(bloco).hexdigest() for bloco in observado] if etapa.startswith("aes") else observado
            resultados.append({"etapa": etapa, "rodada": repeticao, "bytes": len(massa),
                               "duracao_ns": duracao, "cpu_ns": cpu_ns, "hash": hash_resultado})
    saida.write_text(json.dumps(resultados, indent=2) + "\n")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("saida", type=Path)
    executar(parser.parse_args().saida)
