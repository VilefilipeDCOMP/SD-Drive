import argparse
import logging
from pathlib import Path

def main():
    parser = argparse.ArgumentParser(description="Avaliação experimental do SD-Drive")
    parser.add_argument("acao", choices=["funcionais", "falhas", "experimentos", "analisar", "validar", "preparar"])
    parser.add_argument("--saida", type=Path, required=True)
    parser.add_argument("--grupos", nargs="+", default=[])
    parser.add_argument("--repeticoes", type=int, default=3)
    parser.add_argument("--segundos", type=int, default=60)
    args = parser.parse_args()
    logging.basicConfig(level=logging.ERROR)
    if args.acao == "funcionais":
        from funcionais import bateria
        return int(any(caso["estado"] != "passou" for caso in bateria(args.saida.resolve(), args.grupos)))
    if args.acao == "falhas":
        from falhas import bateria
        return int(any(caso["estado"] != "passou" for caso in bateria(args.saida.resolve(), args.grupos)))
    if args.acao in ("analisar", "validar"):
        from analise import executar
        return executar(args.acao, args.saida.resolve())
    if args.acao == "preparar":
        from pre_teste import preparar
        preparar(args.saida.resolve())
        return 0
    from experimentos import executar
    return executar(args.saida.resolve(), args.grupos, args.repeticoes, args.segundos)

if __name__ == "__main__":
    raise SystemExit(main())
