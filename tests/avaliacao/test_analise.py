import pytest

from avaliacao.analise import estimativa, medidas_operacoes, percentil

def test_intervalo_de_confianca_usa_repeticoes_independentes():
    media, inferior, superior = estimativa([1, 2, 3])
    assert media == 2
    assert inferior == pytest.approx(-0.48416, abs=1e-4)
    assert superior == pytest.approx(4.48416, abs=1e-4)
    assert estimativa([1, 2]) == (1.5, None, None)

def test_falha_reduz_disponibilidade_e_fica_fora_da_latencia_de_sucesso():
    registros = [
        {"operacao": "get", "cliente": 0, "inicio_ns": 0, "fim_ns": 1_000_000_000, "bytes": 1_000_000, "sucesso": True},
        {"operacao": "get", "cliente": 1, "inicio_ns": 0, "fim_ns": 2_000_000_000, "bytes": 0, "sucesso": False},
    ]
    medidas = medidas_operacoes(registros, 0, 2_000_000_000)["get"]
    assert medidas["disponibilidade_pct"] == 50
    assert medidas["vazao_MB_s"] == 0.5
    assert medidas["p95_ms"] == 1000
    assert percentil([1, 2, 3, 4], .95) == 4
