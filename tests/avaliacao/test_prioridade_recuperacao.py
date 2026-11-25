from dataclasses import replace
from uuid import uuid4

import dcomp_drive_pb2 as pb
from common.ports import NodeSnapshot
from test_commit import commit_request, prepare_upload

def test_blocos_com_menos_replicas_vivas_entram_primeiro_na_recuperacao():
    metadados, pedido, alocacao, _ = prepare_upload()
    registro = metadados._registry
    alvos = [no.node_id for no in alocacao.chunks[0].targets]
    registro._nodes["reserva"] = NodeSnapshot(
        "reserva", "maquina-reserva", "disco-reserva", "reserva:50052", pb.NODE_ALIVE, 10_000, 0, 10_000)

    segundo = pb.AllocateUploadRequest()
    segundo.CopyFrom(pedido)
    segundo.path = "/segundo"
    segundo.operation_id = str(uuid4())
    segundo.chunks[0].block_id = str(uuid4())
    segundo.excluded_node_ids.append(alvos[0])
    segunda_alocacao = metadados.allocate_upload(segundo)
    metadados.commit_upload(commit_request(segundo, segunda_alocacao))
    metadados.commit_upload(commit_request(pedido, alocacao))

    for no in alvos[:2]:
        registro._nodes[no] = replace(registro._nodes[no], state=pb.NODE_DEAD)
    fila = metadados.list_under_replicated_blocks()
    assert [(bloco["block_id"], bloco["live_replica_count"]) for bloco in fila] == [
        (pedido.chunks[0].block_id, 1), (segundo.chunks[0].block_id, 2)]
