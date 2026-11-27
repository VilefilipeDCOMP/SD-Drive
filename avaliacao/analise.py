import argparse
from collections import defaultdict
import csv
from datetime import datetime
import gzip
import hashlib
import json
from math import ceil, sqrt
from pathlib import Path
from statistics import mean, stdev

T95 = (0, 12.7062, 4.3027, 3.1824, 2.7764, 2.5706, 2.4469, 2.3646, 2.3060, 2.2622)

def jsonl(arquivo):
    if not arquivo.exists():
        return []
    abrir = gzip.open if arquivo.suffix == ".gz" else open
    with abrir(arquivo, "rt") as fonte:
        return [json.loads(linha) for linha in fonte if linha.strip()]

def log(arquivo):
    if not arquivo.exists():
        return
    with gzip.open(arquivo, "rt") as fonte:
        for linha in fonte:
            prefixo, _, conteudo = linha.partition(" ")
            try:
                registro = json.loads(conteudo)
                if not isinstance(registro, dict):
                    continue
                instante = datetime.fromisoformat(prefixo).timestamp()
            except (ValueError, TypeError):
                continue
            yield instante, registro

def percentil(valores, p):
    if not valores:
        return None
    return sorted(valores)[max(0, ceil(p * len(valores)) - 1)]

def estimativa(valores):
    n = len(valores)
    media = mean(valores)
    if n < 3:
        return media, None, None
    if n >= len(T95):
        from scipy.stats import t
        critico = float(t.ppf(0.975, n - 1))
    else:
        critico = T95[n - 1]
    margem = critico * stdev(valores) / sqrt(n)
    return media, media - margem, media + margem

def csv_pronto(destino, linhas, campos):
    with destino.open("w", newline="") as arquivo:
        writer = csv.DictWriter(arquivo, fieldnames=campos, lineterminator="\n")
        writer.writeheader()
        writer.writerows(linhas)

def medidas_operacoes(operacoes, inicio=None, fim=None):
    medidas = {}
    por_tipo = defaultdict(list)
    for op in operacoes:
        por_tipo[op["operacao"]].append(op)
        if op["operacao"] in ("get", "put"):
            por_tipo["total"].append(op)
            por_tipo[f"{op['operacao']}_cliente_{op['cliente']}"].append(op)
    for tipo, itens in por_tipo.items():
        sucesso = [op for op in itens if op["sucesso"]]
        duracoes = [(op["fim_ns"] - op["inicio_ns"]) / 1e6 for op in sucesso]
        janela = (fim - inicio) / 1e9 if inicio is not None else sum(
            (op["fim_ns"] - op["inicio_ns"]) / 1e9 for op in itens)
        medidas[tipo] = {"tentativas": len(itens), "sucessos": len(sucesso),
                         "disponibilidade_pct": 100 * len(sucesso) / len(itens)}
        if janela > 0:
            medidas[tipo].update(vazao_MB_s=sum(op["bytes"] for op in sucesso) / janela / 1e6,
                                 operacoes_s=len(sucesso) / janela)
        if duracoes:
            medidas[tipo].update(latencia_ms=mean(duracoes), p50_ms=percentil(duracoes, 0.50),
                                 p95_ms=percentil(duracoes, 0.95), p99_ms=percentil(duracoes, 0.99))
    return medidas

def eventos_fault(pasta):
    eventos = jsonl(pasta / "eventos.jsonl")
    inicio = next((e["unix_ns"] / 1e9 for e in eventos if e["evento"] in
                   ("falha_injetada", "corrupcao_injetada", "inicio_entrada", "entrada_solicitada", "drain_solicitado",
                    "erro_disco_injetado")), None)
    if inicio is None:
        return [], {}
    linha = []
    for e in eventos:
        if e["evento"] not in ("estado_replicas", "carga_falha"):
            linha.append({"segundos": e["unix_ns"] / 1e9 - inicio, "evento": e["evento"], "fonte": "executor",
                          "detalhes": json.dumps(e, ensure_ascii=False, separators=(",", ":"))})
    copias = []
    for arquivo in pasta.glob("*.log.gz"):
        for instante, registro in log(arquivo):
            evento = registro.get("event")
            if instante < inicio or evento not in ("node.suspect", "node.dead", "node.registered", "recovery.started",
                    "recovery.completed", "storage.corruption_detected", "storage.block_copied", "storage.block_stored"):
                continue
            if evento == "storage.block_copied":
                copias.append((instante - inicio, registro.get("bytes", 0)))
            if evento == "storage.block_stored" and (arquivo.name != "storage-6.log.gz" or not any(
                    e["evento"] == "inicio_entrada" for e in eventos)):
                continue
            linha.append({"segundos": instante - inicio, "evento": evento, "fonte": arquivo.name,
                          "detalhes": json.dumps(registro, ensure_ascii=False, separators=(",", ":"))})
    linha.sort(key=lambda item: item["segundos"])
    def tempo(*nomes):
        return next((item["segundos"] for item in linha if item["evento"] in nomes and item["segundos"] >= 0), None)
    numeros = {"deteccao_s": tempo("nodes_dead", "node.dead"), "restauracao_s": tempo("restaurado"),
               "primeira_copia_s": tempo("recovery.started", "storage.block_copied"),
               "deteccao_corrupcao_s": tempo("storage.corruption_detected", "corrupcao_detectada_por_scrub"),
               "registro_novo_no_s": tempo("registro_confirmado"),
               "primeira_gravacao_novo_no_s": tempo("storage.block_stored"),
               "bytes_copiados": sum(quantidade for _, quantidade in copias)}
    restauracao = numeros["restauracao_s"]
    if restauracao:
        ate_restauracao = sum(quantidade for instante, quantidade in copias if instante <= restauracao)
        numeros["bytes_copiados_ate_restauracao"] = ate_restauracao
        numeros["vazao_recuperacao_MB_s"] = ate_restauracao / restauracao / 1e6
        alvo = next((e.get("minimo") for e in eventos if e["evento"] == "restaurado"), None)
        deficit = next((e["unix_ns"] / 1e9 - inicio for e in eventos
                        if e["evento"] == "estado_replicas" and alvo is not None and e["minimo"] < alvo), None)
        if deficit is not None and 0 <= deficit <= restauracao:
            numeros["janela_vulnerabilidade_observada_s"] = restauracao - deficit
    return linha, {k: v for k, v in numeros.items() if v is not None}

def recursos(pasta):
    dados = defaultdict(lambda: {"cpu": [], "memoria": [], "rede_MB": [], "disco_MB": []})
    def tamanho(valor):
        escala = {"B": 1, "kB": 1e3, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12,
                  "KiB": 1024, "MiB": 1024 ** 2, "GiB": 1024 ** 3, "TiB": 1024 ** 4}
        return float("".join(c for c in valor if c.isdigit() or c == ".")) * escala["".join(c for c in valor if c.isalpha())]
    amostras = jsonl(pasta / "recursos.jsonl.gz")
    for instante in amostras:
        for container in instante.get("containers", []):
            try:
                nome = container["Name"].split("-", 2)[-1].removesuffix("-1")
                registro = dados[nome]
                registro["cpu"].append(float(container["CPUPerc"].rstrip("%")))
                registro["memoria"].append(tamanho(container["MemUsage"].split("/")[0]) / 1024 ** 2)
                registro["rede_MB"].append(sum(tamanho(s) for s in container["NetIO"].split("/")) / 1e6)
                registro["disco_MB"].append(sum(tamanho(s) for s in container["BlockIO"].split("/")) / 1e6)
            except (KeyError, ValueError):
                continue
    finais = {}
    for nome, registro in dados.items():
        if registro["cpu"]:
            finais[nome] = {"cpu_media_pct": mean(registro["cpu"]), "memoria_pico_MiB": max(registro["memoria"])}
            for chave in ("rede_MB", "disco_MB"):
                if len(registro[chave]) > 1:
                    finais[nome][chave] = max(registro[chave]) - min(registro[chave])
    validas = [i for i in amostras if "cpu_gerador_s" in i]
    if len(validas) > 1:
        inicio, fim = validas[0], validas[-1]
        segundos = (fim["unix_ns"] - inicio["unix_ns"]) / 1e9
        finais["gerador"] = {"cpu_media_pct": 100 * (fim["cpu_gerador_s"] - inicio["cpu_gerador_s"]) / segundos}
    return finais

def movimento_storage(pasta):
    def ler(sufixo):
        caminho = pasta / f"metricas-{sufixo}.prom.gz"
        if not caminho.exists():
            return {}
        por_no = {}
        atual = None
        with gzip.open(caminho, "rt") as arquivo:
            for linha in arquivo:
                if linha.startswith("# storage-"):
                    atual = linha[2:].strip()
                    por_no[atual] = {}
                elif atual and linha.startswith(("dcomp_storage_bytes_received_total ", "dcomp_storage_bytes_sent_total{")):
                    metrica, valor = linha.split()
                    por_no[atual][metrica] = float(valor)
        return por_no
    antes, depois = ler("inicio"), ler("fim")
    medido = {}
    chaves = {
        "entrada_bytes": "dcomp_storage_bytes_received_total",
        "leitura_bytes": 'dcomp_storage_bytes_sent_total{op="get"}',
        "transferencia_copia_bytes": 'dcomp_storage_bytes_sent_total{op="copy"}',
    }
    for no, amostra in depois.items():
        if not amostra:
            continue
        medido[f"trafego_{no}"] = {rotulo: max(0, amostra.get(chave, 0) - antes.get(no, {}).get(chave, 0))
                                    for rotulo, chave in chaves.items()}
    return medido

def dados_por_rodada(evidencias, saida):
    linhas, falhas, funcionais, series, cobertura, fases = [], [], [], [], [], []
    arquivo_classes = evidencias / "reclassificacoes.json"
    reclassificadas = json.loads(arquivo_classes.read_text()) if arquivo_classes.exists() else {}
    for arquivo in sorted(evidencias.rglob("resultado.json")):
        pasta = arquivo.parent
        rel = pasta.relative_to(saida.parent).as_posix()
        resultado = json.loads(arquivo.read_text())
        manifesto = pasta / "manifesto.json"
        linha, medidas_falha = eventos_fault(pasta)
        if linha:
            falhas.extend({"evidencia": rel, **item} for item in linha)
        if not manifesto.exists():
            observado = resultado.get("observado")
            resumo = observado if isinstance(observado, str) else "Detalhes na evidência"
            categoria = reclassificadas.get(pasta.relative_to(evidencias).as_posix(), resultado.get("categoria", ""))
            funcionais.append({"id": resultado["id"], "estado": resultado["estado"], "categoria": categoria,
                               "observado": resumo, "evidencia": rel})
            continue
        origem = json.loads(manifesto.read_text())
        chaves = {k: origem[k] for k in ("experimento", "nivel", "rodada")}
        piloto = pasta.relative_to(evidencias).parts[0].startswith("piloto")
        operacoes = [item for item in jsonl(pasta / "operacoes.jsonl") if item["fase"] == "medicao"]
        inicio, fim = resultado.get("inicio_ns"), resultado.get("fim_ns")
        cobertura.append({**chaves, "estado": resultado["estado"], "piloto": piloto, "evidencia": rel,
                           "motivo": resultado.get("erro", "")})
        metricas = medidas_operacoes(operacoes, inicio, fim)
        metricas["falha"] = medidas_falha
        if resultado.get("armazenamento_bytes") is not None:
            metricas["espaco"] = {"razao": resultado["armazenamento_bytes"] / resultado["originais_planejados_bytes"]}
        metricas.update({f"recurso_{k}": v for k, v in recursos(pasta).items()})
        metricas.update(movimento_storage(pasta))
        if ("minimo" in resultado or "recuperacao" in resultado):
            estado = resultado.get("recuperacao", resultado)
            metricas["falha"]["replicas_minimas"] = estado["minimo"]
        for tipo, numeros in metricas.items():
            linhas.extend({**chaves, "tipo": tipo, "metrica": k, "valor": v, "estado": resultado["estado"],
                           "evidencia": rel, "piloto": piloto} for k, v in numeros.items())
        if origem["experimento"] in ("E8", "E9", "E7") and operacoes and not piloto:
            instante = min(item["unix_ns"] for item in operacoes)
            janelas = defaultdict(list)
            for item in operacoes:
                janelas[(item["unix_ns"] - instante) // (2 * 10 ** 9)].append(item)
            for janela, itens in sorted(janelas.items()):
                medidas = medidas_operacoes(itens, 0, 2 * 10 ** 9)
                series.extend({**chaves, "tipo": tipo, "segundos": janela * 2, "evidencia": rel, **valores}
                              for tipo, valores in medidas.items() if tipo in ("put", "get"))
            if resultado["estado"] == "completo":
                momento = {e["evento"]: e["unix_ns"] for e in jsonl(pasta / "eventos.jsonl")}
                primeiro = min(op["unix_ns"] for op in operacoes)
                ultimo = max(op["unix_ns"] + op["fim_ns"] - op["inicio_ns"] for op in operacoes)
                if origem["experimento"] == "E8":
                    limites = [primeiro, momento["inicio_entrada"], momento["registro_confirmado"], ultimo]
                    tipos = ["normal", "entrada", "apos_registro"]
                elif origem["experimento"] == "E7":
                    limites = [primeiro, momento["falha_injetada"], momento["restaurado"], ultimo]
                    tipos = ["normal", "ate_restauracao", "apos_recuperacao"]
                else:
                    falha, restaurado = momento["falha_injetada"], momento["restaurado"]
                    primeira_copia = falha + int(medidas_falha["primeira_copia_s"] * 1e9) if "primeira_copia_s" in medidas_falha else restaurado
                    limites = [primeiro, falha, min(primeira_copia, restaurado), restaurado, ultimo]
                    tipos = ["normal", "fora_sem_copia", "recuperacao", "apos_recuperacao"]
                for fase, de, ate in zip(tipos, limites, limites[1:]):
                    itens = [op for op in operacoes if de <= op["unix_ns"] < ate]
                    if ate <= de:
                        continue
                    medidas = medidas_operacoes(itens, de, ate)
                    fases.extend({**chaves, "tipo": tipo, "fase": fase, "segundos": (ate - de) / 1e9,
                                  "evidencia": rel, **valores}
                                 for tipo, valores in medidas.items() if tipo in ("put", "get"))
    return linhas, falhas, funcionais, series, cobertura, fases

def agregar(linhas):
    grupos = defaultdict(list)
    for item in linhas:
        if not item["piloto"] and item["estado"] == "completo":
            chave = tuple(item[campo] for campo in ("experimento", "nivel", "tipo", "metrica"))
            grupos[chave].append(item["valor"])
    resumo = []
    for (experimento, nivel, tipo, metrica), valores in sorted(grupos.items()):
        media, inferior, superior = estimativa(valores)
        resumo.append({"experimento": experimento, "nivel": nivel, "tipo": tipo, "metrica": metrica,
                       "n": len(valores), "media": media, "ic95_inf": inferior, "ic95_sup": superior})
    return resumo

def graficos(saida, resumo, series):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    imagens = saida / "latex" / "imgs"
    imagens.mkdir(parents=True, exist_ok=True)
    complementares = saida / "graficos-complementares"
    def ordem(texto):
        return int("".join(caracter for caracter in texto if caracter.isdigit()) or 0)
    medidas = {"E4": ("latencia_ms", "listar_tudo", "Tempo de listagem completa (ms)"),
               "E7": ("restauracao_s", "falha", "Tempo até N réplicas (s)"),
               "E8": ("registro_novo_no_s", "falha", "Tempo até registro (s)")}
    ordens = {
        "E6": ("padrao", "cifrado", "leitura-servidor-off"),
        "E7": ("volume-500mb", "volume-1gb", "volume-5gb", "volume-10gb", "nos-8", "copias-1"),
    }
    for exp in sorted({r["experimento"] for r in resumo}):
        metrica, tipo, eixo = medidas.get(exp, ("vazao_MB_s", None, "Vazão útil (MB/s)"))
        dados = [r for r in resumo if r["experimento"] == exp and r["metrica"] == metrica
                 and r["tipo"] in ((tipo,) if tipo else ("put", "get"))]
        if not dados:
            continue
        figura, ax = plt.subplots(figsize=(8, 3.8), layout="constrained")
        ordem_niveis = {nivel: i for i, nivel in enumerate(ordens.get(exp, ()))}
        niveis = sorted({d["nivel"] for d in dados}, key=lambda nivel: (ordem_niveis.get(nivel, ordem(nivel)), nivel))
        for tipo in sorted({d["tipo"] for d in dados}):
            grupo = sorted((d for d in dados if d["tipo"] == tipo), key=lambda d: niveis.index(d["nivel"]))
            nomes = [niveis.index(d["nivel"]) for d in grupo]
            ax.errorbar(nomes, [d["media"] for d in grupo],
                        yerr=[d["ic95_sup"] - d["media"] if d["ic95_sup"] is not None else 0 for d in grupo],
                        marker="o", capsize=4, linestyle="none" if exp in ordens else "-",
                        label={"put": "Escrita", "get": "Leitura"}.get(tipo, eixo))
        ax.set_xticks(range(len(niveis)), niveis, rotation=20, ha="right")
        ax.set(title=f"{exp} · média por configuração", ylabel=eixo)
        ax.grid(axis="y", alpha=.25)
        if exp == "E2":
            p95 = {r["nivel"]: r for r in resumo if r["experimento"] == exp
                   and r["metrica"] == "p95_ms" and r["tipo"] == "total"}
            p95_eixo = ax.twinx()
            niveis_p95 = [(i, p95[nivel]) for i, nivel in enumerate(niveis) if nivel in p95]
            p95_eixo.errorbar([i for i, _ in niveis_p95], [r["media"] for _, r in niveis_p95],
                          yerr=[r["ic95_sup"] - r["media"] if r["ic95_sup"] is not None else 0 for _, r in niveis_p95], capsize=4,
                          linestyle="--", marker="^", color="#752b65", label="p95 (leitura + escrita)")
            p95_eixo.set_ylabel("Latência p95 (ms)")
            handles, labels = ax.get_legend_handles_labels()
            p95_linhas, p95_rotulos = p95_eixo.get_legend_handles_labels()
            ax.legend(handles + p95_linhas, labels + p95_rotulos)
        else:
            ax.legend()
        figura.savefig(imagens / f"{exp}.png", dpi=160)
        plt.close(figura)
    grupos = defaultdict(list)
    for linha in series:
        if linha["experimento"] in ("E8", "E9"):
            grupos[(linha["experimento"], linha["evidencia"])].append(linha)
    for (exp, evidencia), itens in grupos.items():
        figura, eixos = plt.subplots(3, 1, figsize=(8, 7), sharex=True, layout="constrained")
        for tipo, label in (("put", "Escrita"), ("get", "Leitura")):
            dados = sorted((i for i in itens if i["tipo"] == tipo), key=lambda i: i["segundos"])
            for ax, metrica in zip(eixos, ("vazao_MB_s", "p95_ms", "disponibilidade_pct")):
                ax.plot([i["segundos"] for i in dados], [i.get(metrica) for i in dados], marker=".", label=label)
                ax.grid(axis="y", alpha=.25)
        eventos, _ = eventos_fault(saida.parent / evidencia)
        ambiente = jsonl(saida.parent / evidencia / "eventos.jsonl")
        operacoes = [op for op in jsonl(saida.parent / evidencia / "operacoes.jsonl") if op["fase"] == "medicao"]
        primeira = min(op["unix_ns"] for op in operacoes) / 1e9
        inicio = next(e["unix_ns"] / 1e9 for e in ambiente if e["evento"] in ("inicio_entrada", "falha_injetada"))
        marcas = {"inicio_entrada": "Entrada", "registro_confirmado": "Registro",
                  "falha_injetada": "Falha", "nodes_dead": "DEAD", "recovery.started": "Início da cópia",
                  "restaurado": "N do arquivo de referência"}
        for nome, legenda in marcas.items():
            evento = next((e for e in eventos if e["evento"] == nome), None)
            if evento:
                for ax in eixos:
                    ax.axvline(evento["segundos"] + inicio - primeira, ls="--", linewidth=.9, alpha=.65,
                               label=legenda if ax is eixos[0] else None)
        eixos[0].set(ylabel="MB/s")
        eixos[1].set(ylabel="p95 (ms)")
        eixos[2].set(ylabel="Sucesso (%)", xlabel="Tempo desde a primeira operação medida (s)", ylim=(-5, 105))
        eixos[0].legend(ncol=3, fontsize=8)
        rodada = itens[0]["rodada"]
        pasta_grafico = imagens if rodada == 1 else complementares
        pasta_grafico.mkdir(exist_ok=True)
        figura.suptitle(f"{exp} · rodada {rodada}")
        figura.savefig(pasta_grafico / f"{exp}-linha-{rodada}.png", dpi=160)
        plt.close(figura)

def checksums(evidencias, saida):
    arquivos = [
        arquivo for arquivo in evidencias.rglob("*")
        if arquivo.is_file() and arquivo.suffix != ".tmp"
    ]

    for pasta, extensoes in (
        (saida, {".csv", ".zip"}),
        (saida / "graficos-complementares", {".png"}),
        (saida / "latex" / "imgs", {".png", ".jpg"}),
    ):
        if pasta.exists():
            arquivos.extend(
                arquivo for arquivo in pasta.iterdir()
                if arquivo.is_file() and arquivo.suffix in extensoes
            )

    linhas = []
    for arquivo in sorted(set(arquivos)):
        with arquivo.open("rb") as fonte:
            digest = hashlib.file_digest(fonte, "sha256").hexdigest()
        linhas.append(f"{digest}  {arquivo.relative_to(saida.parent).as_posix()}")

    (saida / "SHA256SUMS").write_text("\n".join(linhas) + "\n")

def lacunas(evidencias, cobertura):
    matriz = evidencias / "campanha" / "matriz.json"
    if not matriz.exists():
        candidatas = sorted(pasta for pasta in evidencias.glob("*/matriz.json") if not pasta.parent.name.startswith("piloto"))
        if not candidatas:
            return [{"experimento": "E1–E9", "nivel": "campanha", "estado": "pendente", "motivo": "Matriz da campanha ausente"}]
        matriz = candidatas[0]
    dispensas = evidencias / "limites.json"
    limites = json.loads(dispensas.read_text()) if dispensas.exists() else {}
    prontas = defaultdict(set)
    for linha in cobertura:
        if not linha["piloto"] and linha["estado"] == "completo":
            prontas[linha["experimento"], linha["nivel"]].add(linha["rodada"])
    faltantes = []
    for experimento, niveis in json.loads(matriz.read_text()).items():
        for nivel, _ in niveis:
            quantidade = len(prontas[experimento, nivel])
            if quantidade >= 3:
                continue
            chave = f"{experimento}:{nivel}"
            limite = limites.get(chave)
            conferido = limite and (evidencias / limite["evidencia"]).is_file()
            faltantes.append({"experimento": experimento, "nivel": nivel,
                              "estado": "limitação documentada" if conferido else "pendente",
                              "motivo": limite["motivo"] if conferido else f"{quantidade}/3 rodadas completas",
                              "evidencia": limite["evidencia"] if conferido else ""})
    return faltantes

def numero_pt(valor, formato):
    return format(valor, formato).replace(".", ",")

def interpretacao(indice):
    notas = []
    def media(exp, nivel, tipo, metrica):
        item = indice.get((exp, nivel, tipo, metrica))
        return item["media"] if item and item["n"] >= 3 else None

    base = media("E1", "nos-3", "total", "vazao_MB_s")
    if base:
        ganhos = []
        for nos in (5, 8, 12):
            valor = media("E1", f"nos-{nos}", "total", "vazao_MB_s")
            if valor is not None:
                ganho = valor / base
                ganhos.append(f"{nos} nós com {numero_pt(ganho, '.2f')}× e eficiência de {numero_pt(100 * ganho / (nos / 3), '.1f')}%")
        if ganhos:
            notas.append(f"**E1.** A base de três nós registrou {numero_pt(base, '.2f')} MB/s. As razões observadas foram "
                         f"{', '.join(ganhos)}. A eficiência usa a razão de escala em relação aos três nós. "
                         "O crescimento ficou distante do linear neste host. As rodadas não demonstram aumento de vazão entre 3 e 12 nós "
                         "nem localizam um ponto de saturação. A concentração de dados observada limita o uso dos nós adicionais.")
    limites = []
    anterior = None
    for clientes in (1, 2, 4, 8, 16, 32):
        nivel = f"clientes-{clientes}"
        vazao = media("E2", nivel, "total", "vazao_MB_s")
        p95 = media("E2", nivel, "total", "p95_ms")
        if vazao is None or p95 is None:
            continue
        if anterior and anterior[1] > 0 and anterior[2] > 0 and vazao / anterior[1] < 1.10 and p95 / anterior[2] >= 1.25:
            limites.append((anterior[0], clientes, vazao / anterior[1], p95 / anterior[2]))
        anterior = clientes, vazao, p95
    if limites:
        menor, maior, vazao, p95 = limites[0]
        notas.append(f"**E2.** A primeira transição que atende ao critério de saturação observado foi de {menor} para "
                     f"{maior} clientes, com variação de {numero_pt(100 * (vazao - 1), '+.1f')}% na vazão e "
                     f"{numero_pt(100 * (p95 - 1), '+.1f')}% no p95. O critério usa ganho inferior a 10% e aumento de p95 de pelo menos 25%. "
                     "A transição é candidata a ponto de saturação, com incerteza na vazão e no p95.")
    comparacoes = []
    for nivel, tipo, nome in (("cifrado", "put", "cifra na escrita"), ("cifrado", "get", "cifra na leitura"),
                              ("leitura-servidor-off", "get", "leitura sem a verificação adicional no storage")):
        original = media("E6", "padrao", tipo, "vazao_MB_s")
        alternativa = media("E6", nivel, tipo, "vazao_MB_s")
        if original and alternativa is not None:
            comparacoes.append(f"{nome} {numero_pt(100 * (alternativa / original - 1), '+.1f')}%")
    if comparacoes:
        notas.append(f"**E6.** Variação observada na vazão em relação à configuração padrão, com "
                     f"{', '.join(comparacoes)}. A dispersão das rodadas e a cobertura limitada de CPU do gerador "
                     "impedem quantificar com confiança o efeito isolado de cada recurso.")
    tempo = media("E7", "volume-1gb", "falha", "restauracao_s")
    if tempo is not None:
        comparacoes = []
        for nivel, descricao in (("volume-500mb", "500 MB"), ("nos-8", "oito nós"),
                                 ("copias-1", "uma cópia por vez")):
            alternativa = media("E7", nivel, "falha", "restauracao_s")
            if alternativa is not None:
                comparacoes.append(f"{numero_pt(alternativa, '.1f')} s com {descricao}")
        if comparacoes:
            notas.append(f"**E7.** O perfil de 1 GB, cinco nós e duas cópias simultâneas restaurou N em "
                         f"{numero_pt(tempo, '.1f')} s em média. As séries comparáveis registraram {', '.join(comparacoes)}. "
                         "A média aumentou de 500 MB para 1 GB, com incerteza na magnitude da diferença. "
                         "A média com oito nós não diminuiu, e a dispersão impede concluir o efeito da adição de nós ou de variar a concorrência.")
    return notas

def formatar_estimativa(media, superior, n):
    valor = numero_pt(media, ".2f")
    if superior is None:
        return f"{valor} (n={n}, sem IC)"
    margem = numero_pt(superior - media, ".2f")
    return f"{valor} ± {margem}"

def tabela_fases(fases):
    tabela = ["| Experimento | Fase | Operação | Rodadas com tentativas | Vazão (MB/s) | p95 (ms) | Sucesso (%) |",
              "|---|---|---|---:|---:|---:|---:|"]
    cenarios = (
        ("E7", "volume-1gb", (("normal", "Antes da falha"), ("ate_restauracao", "Falha até N"))),
        ("E8", "entrada", (("normal", "Antes da entrada"), ("entrada", "Entrada até registro"), ("apos_registro", "Após registro"))),
        ("E9", "queda", (("normal", "Normal"), ("fora_sem_copia", "Falha até início de cópia"),
                         ("recuperacao", "Cópia até N do arquivo"), ("apos_recuperacao", "Após N do arquivo"))),
    )
    for exp, nivel, etapas in cenarios:
        for fase, rotulo in etapas:
            for tipo, operacao in (("get", "Leitura"), ("put", "Escrita")):
                grupo = [r for r in fases if (r["experimento"], r["nivel"], r["fase"], r["tipo"]) == (exp, nivel, fase, tipo)]
                celulas = []
                for metrica in ("vazao_MB_s", "p95_ms", "disponibilidade_pct"):
                    valores = [r[metrica] for r in grupo if metrica in r]
                    if not valores:
                        celulas.append("-")
                        continue
                    media, _, superior = estimativa(valores)
                    celulas.append(formatar_estimativa(media, superior, len(valores)))
                tabela.append(f"| {exp} | {rotulo} | {operacao} | {len(grupo)} | {' | '.join(celulas)} |")
    return tabela

def tabela_trafego_e1(indice):
    tabela = ["| Nós em E1 | Rodadas | Storage 1 | Storage 2 | Storage 3 | Nós adicionais |",
              "|---|---:|---:|---:|---:|---:|"]
    for nos in (3, 5, 8, 12):
        nivel = f"nos-{nos}"
        base = indice.get(("E1", nivel, "trafego_storage-1", "entrada_bytes"))
        if not base:
            continue
        celulas = []
        for grupo in ((1,), (2,), (3,), range(4, nos + 1)):
            medidas = []
            for metrica in ("entrada_bytes", "leitura_bytes", "transferencia_copia_bytes"):
                dados = [indice.get(("E1", nivel, f"trafego_storage-{no}", metrica)) for no in grupo]
                if dados and all(d and d["n"] == base["n"] for d in dados):
                    total = sum(d["media"] * d["n"] for d in dados) / 1e6
                    medidas.append(numero_pt(total, ".2f").removesuffix(",00"))
                else:
                    medidas.append("-")
            celulas.append(" / ".join(medidas) if grupo else "-")
        tabela.append(f"| {nos} | {base['n']} | {' | '.join(celulas)} |")
    return tabela

def resumo_integridade(linhas):
    totais = defaultdict(int)
    for linha in linhas:
        if (linha["tipo"] == "get" and linha["metrica"] in ("sucessos", "tentativas")
                and linha["estado"] == "completo" and not linha["piloto"]):
            totais[linha["metrica"]] += linha["valor"]
    if not totais["tentativas"]:
        return []
    entregues = f"{totais['sucessos']:,}".replace(",", ".")
    tentativas = f"{totais['tentativas']:,}".replace(",", ".")
    return [f"Na fase de medição da campanha, **{entregues}/{tentativas} operações de leitura** concluíram com sucesso e verificação de SHA-256. "
            "A contagem é por operação, com leituras repetidas do mesmo arquivo, e usa apenas rodadas completas. "
            "Aquecimentos, pilotos e testes funcionais ficam fora desse total."]

def relatorio(saida, evidencias, resumo, funcionais, cobertura, fases, linhas):
    modelo = Path(__file__).with_name("relatorio_modelo.md")
    if not modelo.exists():
        return
    tabela = ["| Caso | Resultado | Categoria | Evidência |", "|---|---|---|---|"]
    for caso in funcionais:
        caminho = "../" + caso["evidencia"] + "/resultado.json"
        tabela.append(f"| {caso['id']} | {caso['estado']} | {caso['categoria'] or '—'} | [Resultado]({caminho}) |")
    grupos = defaultdict(list)
    for linha in cobertura:
        if not linha["piloto"]:
            grupos[(linha["experimento"], linha["nivel"])].append(linha)
    campanha = ["| Experimento | Configuração | Completas/rodadas | Leitura (MB/s) | Escrita (MB/s) | Medida específica |",
                "|---|---|---:|---:|---:|---|"]
    indice = {(r["experimento"], r["nivel"], r["tipo"], r["metrica"]): r for r in resumo}
    medidas = {"E4": ("listar_tudo", "latencia_ms", "ms de listagem"), "E5": ("espaco", "razao", "× de espaço"),
               "E7": ("falha", "restauracao_s", "s até N"), "E8": ("falha", "registro_novo_no_s", "s até registro"),
               "E9": ("falha", "restauracao_s", "s até N")}
    def formatar(dado):
        if not dado:
            return "-"
        return formatar_estimativa(dado["media"], dado["ic95_sup"], dado["n"])
    for (exp, nivel), rodadas in sorted(grupos.items()):
        leitura, escrita = (formatar(indice.get((exp, nivel, tipo, "vazao_MB_s"))) for tipo in ("get", "put"))
        completas = sum(r["estado"] == "completo" for r in rodadas)
        especifica = "—"
        if exp in medidas:
            tipo, metrica, unidade = medidas[exp]
            valor = indice.get((exp, nivel, tipo, metrica))
            if valor:
                especifica = f"{formatar(valor)} {unidade}"
        campanha.append(f"| {exp} | {nivel} | {completas}/{len(rodadas)} | {leitura} | {escrita} | {especifica} |")
    complementares = ["| Cenário | Medida | Média e margem do IC de 95% | Rodadas |",
                      "|---|---|---:|---:|"]
    for exp, nivel, tipo, metrica, rotulo in (
        ("E2", "clientes-8", "total", "latencia_ms", "Latência média (ms)"),
        ("E2", "clientes-8", "total", "p95_ms", "Latência p95 (ms)"),
        ("E2", "clientes-16", "total", "latencia_ms", "Latência média (ms)"),
        ("E2", "clientes-16", "total", "p95_ms", "Latência p95 (ms)"),
        ("E3", "bytes-1000", "get", "operacoes_s", "Leituras (operações/s)"),
        ("E3", "bytes-1000", "get", "latencia_ms", "Latência de leitura (ms)"),
        ("E3", "bytes-1000", "put", "operacoes_s", "Escritas (operações/s)"),
        ("E3", "bytes-1000", "put", "latencia_ms", "Latência de escrita (ms)"),
        ("E3", "bytes-100000000", "get", "latencia_ms", "Latência de leitura (ms)"),
        ("E3", "bytes-100000000", "put", "latencia_ms", "Latência de escrita (ms)"),
        ("E4", "arquivos-1000", "stat", "latencia_ms", "Consulta de metadados (ms)"),
        ("E4", "arquivos-1000", "reinicio", "latencia_ms", "Reinício até consulta válida (ms)"),
        ("E4", "arquivos-1000", "recurso_central", "memoria_pico_MiB", "Pico amostrado de memória do central (MiB)"),
        *(("E5", f"replicas-{n}", "put", "latencia_ms", "Tempo por escrita (ms)") for n in range(1, 5)),
        *(("E6", nivel, tipo, "cpu_media_pct", rotulo) for nivel in ("padrao", "cifrado", "leitura-servidor-off")
          for tipo, rotulo in (("recurso_central", "CPU do central (%)"), ("recurso_storage-1", "CPU do storage-1 (%)"),
                              ("recurso_gerador", "CPU do gerador (%)"))),
        *(("E7", nivel, "falha", "vazao_recuperacao_MB_s", "Vazão de re-replicação (MB/s)")
          for nivel in ("volume-500mb", "volume-1gb", "nos-8", "copias-1")),
        ("E7", "volume-1gb", "falha", "janela_vulnerabilidade_observada_s", "Janela observada abaixo de N (s)"),
        ("E9", "queda", "falha", "janela_vulnerabilidade_observada_s", "Janela observada abaixo de N (s)"),
        ("E9", "queda", "falha", "vazao_recuperacao_MB_s", "Vazão de re-replicação até N (MB/s)"),
    ):
        dado = indice.get((exp, nivel, tipo, metrica))
        if dado:
            complementares.append(f"| {exp} / {nivel} | {rotulo} | {formatar(dado)} | {dado['n']} |")
    recursos_e1 = ["| E1 | Componente | CPU (%) | Memória (MiB) | Disco (MB) | Rede (MB) |",
                   "|---|---|---:|---:|---:|---:|"]
    for nivel in ("nos-3", "nos-12"):
        for tipo, rotulo in (("recurso_central", "Central"), ("recurso_storage-1", "Storage-1"), ("recurso_gerador", "Gerador")):
            valores = [indice.get(("E1", nivel, tipo, metrica))
                       for metrica in ("cpu_media_pct", "memoria_pico_MiB", "disco_MB", "rede_MB")]
            if any(valores):
                celulas = [f"{formatar(dado)} (n={dado['n']})" if dado and dado["ic95_sup"] is not None else formatar(dado)
                           for dado in valores]
                recursos_e1.append(f"| {nivel} | {rotulo} | {' | '.join(celulas)} |")
    imagens = [f"![{arquivo.stem}]({arquivo.relative_to(saida).as_posix()})"
               for arquivo in sorted((saida / "latex" / "imgs").glob("E*.png"))]
    pendencias = lacunas(evidencias, cobertura)
    limites = []
    for linha in pendencias:
        link = f" [Evidência](../{evidencias.name}/{linha['evidencia']})" if linha.get("evidencia") else ""
        limites.append(f"- **{linha['experimento']} · {linha['nivel']}** ({linha['estado']}). {linha['motivo']}{link}")
    texto = modelo.read_text()
    for marcador, conteudo in (("@FUNCIONAIS@", tabela), ("@CAMPANHA@", campanha), ("@COMPLEMENTARES@", complementares),
                             ("@RECURSOS@", recursos_e1), ("@TRAFEGO_E1@", tabela_trafego_e1(indice)),
                             ("@INTEGRIDADE@", resumo_integridade(linhas)),
                             ("@FASES@", tabela_fases(fases)), ("@FIGURAS@", imagens),
                             ("@LIMITES@", limites), ("@INTERPRETACAO@", interpretacao(indice))):
        separador = "\n\n" if marcador in ("@FIGURAS@", "@INTERPRETACAO@") else "\n"
        texto = texto.replace(marcador, separador.join(conteudo))
    (saida / "RELATORIO.md").write_text(texto)

def executar(acao, evidencias):
    evidencias = Path(evidencias)
    saida = evidencias.parent / "relatorio"
    if acao == "validar":
        conteudo = (saida / "SHA256SUMS").read_text().splitlines()
        for linha in conteudo:
            digest, caminho = linha.split("  ", 1)
            with (saida.parent / caminho).open("rb") as arquivo:
                if hashlib.file_digest(arquivo, "sha256").hexdigest() != digest:
                    raise ValueError(f"Checksum inválido: {caminho}")
        print(f"{len(conteudo)} arquivos verificados")
        with (saida / "cobertura.csv").open() as arquivo:
            cobertura = [{**linha, "piloto": linha["piloto"] == "True"} for linha in csv.DictReader(arquivo)]
        faltantes = [linha for linha in lacunas(evidencias, cobertura) if linha["estado"] == "pendente"]
        for linha in faltantes:
            print(linha["experimento"], linha["nivel"], linha["motivo"])
        return int(bool(faltantes))
    saida.mkdir(exist_ok=True)
    linhas, falhas, funcionais, series, cobertura, fases = dados_por_rodada(evidencias, saida)
    resumo = agregar(linhas)
    campos = ["experimento", "nivel", "rodada"]
    csv_pronto(saida / "metricas-por-rodada.csv", linhas, campos + ["tipo", "metrica", "valor", "estado", "evidencia", "piloto"])
    csv_pronto(saida / "medias-e-ic95.csv", resumo, campos[:2] + ["tipo", "metrica", "n", "media", "ic95_inf", "ic95_sup"])
    csv_pronto(saida / "cobertura.csv", cobertura, campos + ["estado", "piloto", "evidencia", "motivo"])
    csv_pronto(saida / "funcionais-e-falhas.csv", funcionais, ["id", "estado", "categoria", "observado", "evidencia"])
    csv_pronto(saida / "linhas-do-tempo.csv", falhas, ["evidencia", "segundos", "evento", "fonte", "detalhes"])
    colunas = campos + ["tipo", "segundos", "evidencia", "tentativas", "sucessos", "disponibilidade_pct",
                        "vazao_MB_s", "operacoes_s", "latencia_ms", "p50_ms", "p95_ms", "p99_ms"]
    csv_pronto(saida / "series-temporais.csv", series, colunas)
    for experimento in ("E7", "E8", "E9"):
        csv_pronto(saida / f"fases-{experimento.lower()}.csv", (f for f in fases if f["experimento"] == experimento),
                   ["fase", *colunas])
    graficos(saida, resumo, series)
    checksums(evidencias, saida)
    relatorio(saida, evidencias, resumo, funcionais, cobertura, fases, linhas)
    print(f"{len(cobertura)} rodadas e {len(funcionais)} casos processados")
    return 0

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("acao", choices=["analisar", "validar"])
    parser.add_argument("evidencias", type=Path)
    args = parser.parse_args()
    raise SystemExit(executar(args.acao, args.evidencias.resolve()))
