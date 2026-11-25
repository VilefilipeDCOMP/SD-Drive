from dataclasses import replace

import pytest

import dcomp_drive_pb2 as pb
from common.ports import NodeSnapshot
from metadata.service import AllocationError
from test_commit import prepare_upload, commit_request
from test_lifecycle import Context

def test_recovery_queries_only_reference_active_committed_blocks():
    service, request, allocation, _ = prepare_upload(write_quorum=2)
    assert service.list_under_replicated_blocks() == []
    service.commit_upload(commit_request(request, allocation, copies=2))
    block_id = request.chunks[0].block_id
    assert len(service.list_healthy_sources(block_id)) == 2
    assert service.list_under_replicated_blocks()[0]["live_replica_count"] == 2
    node_id = allocation.chunks[0].targets[0].node_id
    assert service.list_blocks_on_node(node_id)[0]["block_id"] == block_id
    service.Delete(pb.DeleteRequest(path=request.path), Context())
    assert service.list_blocks_on_node(node_id) == []

def test_recovery_destination_respects_existing_domains_and_exclusions():
    service, request, allocation, _ = prepare_upload(write_quorum=2)
    service.commit_upload(commit_request(request, allocation, copies=2))
    destination = service.select_destination(request.chunks[0].block_id, set())
    assert destination.node_id == allocation.chunks[0].targets[2].node_id
    import pytest
    from metadata.service import AllocationError
    with pytest.raises(AllocationError):
        service.select_destination(request.chunks[0].block_id, {destination.node_id})

def test_invalid_replica_is_excluded_from_download_and_sources():
    service, request, allocation, _ = prepare_upload()
    service.commit_upload(commit_request(request, allocation))
    block_id = request.chunks[0].block_id
    node_id = allocation.chunks[0].targets[0].node_id
    service.mark_replica_invalid(block_id, node_id)
    service.mark_replica_invalid(block_id, node_id)
    assert len(service.list_healthy_sources(block_id)) == 2
    result = service.resolve_download(pb.ResolveDownloadRequest(path=request.path))
    assert len(result.chunks[0].replicas) == 2
    assert result.file.replication_state == pb.REPLICATION_UNDER_REPLICATED

def test_recovered_receipt_restores_replication_without_breaking_commit_retry():
    service, request, allocation, _ = prepare_upload(write_quorum=2)
    original = commit_request(request, allocation, copies=2)
    result = service.commit_upload(original)
    target = service.select_destination(request.chunks[0].block_id, set())
    receipt = pb.BlockReceipt(block_id=request.chunks[0].block_id, node_id=target.node_id, stored_size_bytes=100, verified_storage_sha256=b"b" * 32)
    service.register_recovered_replica(receipt.block_id, receipt)
    service.register_recovered_replica(receipt.block_id, receipt)
    assert service.list_under_replicated_blocks() == []
    assert service.commit_upload(original) == result
    assert len(service.resolve_download(pb.ResolveDownloadRequest(path=request.path)).chunks[0].replicas) == 3

def test_gc_protects_active_versions_and_pending_but_exposes_deleted_blocks():
    service, request, allocation, _ = prepare_upload()
    assert service.gc_candidates() == []
    service.commit_upload(commit_request(request, allocation))
    assert service.gc_candidates() == []
    service.Delete(pb.DeleteRequest(path=request.path), Context())
    candidates = service.gc_candidates()
    assert len(candidates) == 3
    assert {item["block_id"] for item in candidates} == {request.chunks[0].block_id}

def test_gc_includes_expired_and_cancelled_partial_uploads():
    service, request, allocation, now = prepare_upload()
    now[0] += 10
    assert len(service.gc_candidates()) == 3
    assert not service._reserved

def test_confirmed_gc_releases_capacity_once_and_rejects_active_blocks():
    import pytest
    from metadata.service import AllocationError
    service, request, allocation, _ = prepare_upload()
    service.commit_upload(commit_request(request, allocation))
    with pytest.raises(AllocationError):
        service.acknowledge_gc(request.chunks[0].block_id, allocation.chunks[0].targets[0].node_id)
    service.Delete(pb.DeleteRequest(path=request.path), Context())
    for candidate in service.gc_candidates():
        service.acknowledge_gc(candidate["block_id"], candidate["node"].node_id)
        service.acknowledge_gc(candidate["block_id"], candidate["node"].node_id)
    assert service.gc_candidates() == []
    assert not service._reserved

def test_controller_can_report_recovery_job_state():
    service, request, allocation, _ = prepare_upload(write_quorum=2)
    service.commit_upload(commit_request(request, allocation, copies=2))
    service.set_recovery_state(request.chunks[0].block_id, True)
    assert service.resolve_download(pb.ResolveDownloadRequest(path=request.path)).file.replication_state == pb.REPLICATION_RECOVERING
    service.set_recovery_state(request.chunks[0].block_id, False)
    assert service.resolve_download(pb.ResolveDownloadRequest(path=request.path)).file.replication_state == pb.REPLICATION_UNDER_REPLICATED

def test_recovery_source_uses_current_address_after_node_restart():
    service, request, allocation, _ = prepare_upload()
    service.commit_upload(commit_request(request, allocation))
    node_id = allocation.chunks[0].targets[0].node_id
    registry = service._registry
    registry._nodes[node_id] = replace(registry._nodes[node_id], grpc_target="novo:50052")
    assert service.list_healthy_sources(request.chunks[0].block_id)[0].grpc_target == "novo:50052"

def test_drain_apos_recibo_valido_troca_replica_e_libera_apenas_a_origem_para_gc():
    service, request, allocation, _ = prepare_upload()
    original = commit_request(request, allocation)
    committed = service.commit_upload(original)
    bloco = request.chunks[0]
    origem = allocation.chunks[0].targets[0].node_id
    registry = service._registry
    registry._nodes[origem] = replace(registry._nodes[origem], state=pb.NODE_DRAINING)
    registry._nodes["novo"] = NodeSnapshot("novo", "maquina-nova", "disco-novo", "novo:50052", pb.NODE_ALIVE, 10000, 0, 10000)
    destino = service.select_destination(bloco.block_id, {origem})
    assert destino.node_id == "novo"
    assert len(service.list_healthy_sources(bloco.block_id)) == 3
    assert service.gc_candidates() == []

    recibo = pb.BlockReceipt(block_id=bloco.block_id, node_id=destino.node_id, stored_size_bytes=100)
    with pytest.raises(AllocationError):
        service.register_recovered_replica(bloco.block_id, recibo, origem)
    assert service.gc_candidates() == []
    assert origem in {no.node_id for no in service.list_healthy_sources(bloco.block_id)}

    recibo.verified_storage_sha256 = bloco.storage_sha256
    service.register_recovered_replica(bloco.block_id, recibo, origem)
    replicas = {no.node_id for no in service.list_healthy_sources(bloco.block_id)}
    assert len(replicas) == 3 and "novo" in replicas and origem not in replicas
    assert service.commit_upload(original) == committed
    assert {item["node"].node_id for item in service.gc_candidates()} == {origem}
    service.acknowledge_gc(bloco.block_id, origem)
    assert service.gc_candidates() == []
