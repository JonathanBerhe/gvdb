"""Unit tests for GVDBClient that run without a server."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import grpc
import pytest

from gvdb import GVDBClient
from gvdb.client import _to_proto_metadata
from gvdb.pb import vectordb_pb2 as pb


class _ScalarStub:
    """Zero-dimensional scalar stub that implements the NumPy scalar interface."""

    ndim = 0

    def __init__(self, value):
        self._value = value

    def item(self):
        return self._value


class _ArrayStub:
    """One-dimensional array stub that the client must not unwrap into a scalar."""

    ndim = 1

    def item(self):
        return 1


class TestClientChannelOptions:
    def test_default_uses_insecure_channel(self):
        with (
            patch("gvdb.client.grpc.insecure_channel") as insecure_mock,
            patch("gvdb.client.grpc.secure_channel") as secure_mock,
        ):
            client = GVDBClient("localhost:50051")
            insecure_mock.assert_called_once()
            secure_mock.assert_not_called()
            client.close()
            insecure_mock.return_value.close.assert_called_once()

    def test_tls_true_uses_secure_channel_with_default_creds(self):
        with (
            patch("gvdb.client.grpc.ssl_channel_credentials") as ssl_creds,
            patch("gvdb.client.grpc.secure_channel") as secure_mock,
            patch("gvdb.client.grpc.insecure_channel") as insecure_mock,
        ):
            client = GVDBClient("gvdb.example.com:50051", api_key="secret", tls=True)
            ssl_creds.assert_called_once_with()
            secure_mock.assert_called_once()
            assert secure_mock.call_args.args == (
                "gvdb.example.com:50051",
                ssl_creds.return_value,
            )
            insecure_mock.assert_not_called()
            client.close()
            secure_mock.return_value.close.assert_called_once()

    def test_custom_credentials_uses_secure_channel(self):
        creds = MagicMock(spec=grpc.ChannelCredentials)
        with (
            patch("gvdb.client.grpc.secure_channel") as secure_mock,
            patch("gvdb.client.grpc.insecure_channel") as insecure_mock,
        ):
            client = GVDBClient("gvdb.example.com:50051", credentials=creds)
            secure_mock.assert_called_once()
            assert secure_mock.call_args.args == ("gvdb.example.com:50051", creds)
            insecure_mock.assert_not_called()
            client.close()
            secure_mock.return_value.close.assert_called_once()

    def test_custom_channel_not_closed_by_client(self):
        custom_channel = MagicMock(spec=grpc.Channel)
        with (
            patch("gvdb.client.grpc.secure_channel") as secure_mock,
            patch("gvdb.client.grpc.insecure_channel") as insecure_mock,
        ):
            with GVDBClient(channel=custom_channel) as client:
                assert client._channel is custom_channel
            secure_mock.assert_not_called()
            insecure_mock.assert_not_called()
            custom_channel.close.assert_not_called()

    def test_channel_with_tls_or_credentials_raises(self):
        custom_channel = MagicMock(spec=grpc.Channel)
        creds = MagicMock(spec=grpc.ChannelCredentials)
        with pytest.raises(ValueError, match="cannot set 'channel'"):
            GVDBClient(channel=custom_channel, tls=True)
        with pytest.raises(ValueError, match="cannot set 'channel'"):
            GVDBClient(channel=custom_channel, credentials=creds)


class TestGetReturnMetadata:
    def test_get_requests_metadata_by_default(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client._stub.Get.return_value = pb.GetResponse(
                vectors=[
                    pb.VectorWithId(
                        id=1,
                        vector=pb.Vector(values=[0.1, 0.2], dimension=2),
                        metadata=pb.Metadata(
                            fields={"tag": pb.MetadataValue(string_value="a")}
                        ),
                    )
                ]
            )
            rows = client.get("docs", [1])
            req = client._stub.Get.call_args.args[0]
            assert req.collection_name == "docs"
            assert list(req.ids) == [1]
            assert req.return_metadata is True
            assert rows == [
                {"id": 1, "vector": pytest.approx([0.1, 0.2]), "metadata": {"tag": "a"}}
            ]

    def test_get_can_disable_return_metadata(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client._stub.Get.return_value = pb.GetResponse()
            client.get("docs", [1], return_metadata=False)
            req = client._stub.Get.call_args.args[0]
            assert req.return_metadata is False


class TestListVectors:
    def test_sends_the_page_and_maps_the_response(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            response = pb.ListVectorsResponse(total_count=3, has_more=True)
            first = response.vectors.add(id=7)
            first.vector.values.extend([0.5, 1.5])
            first.metadata.fields["tag"].string_value = "a"
            response.vectors.add(id=8).vector.values.extend([2.0, 3.0])
            client._stub.ListVectors.return_value = response

            page = client.list_vectors("docs", limit=2, offset=4, include_metadata=True)

            req = client._stub.ListVectors.call_args.args[0]
            assert req.collection_name == "docs"
            assert req.limit == 2
            assert req.offset == 4
            assert req.include_metadata is True
            assert page.total_count == 3
            assert page.has_more is True
            assert page.vectors == [
                {"id": 7, "vector": [0.5, 1.5], "metadata": {"tag": "a"}},
                {"id": 8, "vector": [2.0, 3.0]},
            ]

    def test_defaults(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client._stub.ListVectors.return_value = pb.ListVectorsResponse()
            page = client.list_vectors("docs")
            req = client._stub.ListVectors.call_args.args[0]
            assert req.limit == 20
            assert req.offset == 0
            assert req.include_metadata is False
            assert page.vectors == []
            assert page.has_more is False


class TestHybridSearchWeights:
    def test_sends_no_weight_that_the_caller_does_not_set(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client._stub.HybridSearch.return_value = pb.HybridSearchResponse()
            client.hybrid_search("docs", text_query="running")
            req = client._stub.HybridSearch.call_args.args[0]
            assert not req.HasField("vector_weight")
            assert not req.HasField("text_weight")
            assert not req.HasField("sparse_weight")

    def test_sends_a_weight_of_zero(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client._stub.HybridSearch.return_value = pb.HybridSearchResponse()
            client.hybrid_search(
                "docs", query_vector=[1.0, 0.0], text_query="running", text_weight=0.0
            )
            req = client._stub.HybridSearch.call_args.args[0]
            assert req.HasField("text_weight")
            assert req.text_weight == 0.0
            assert not req.HasField("vector_weight")


class TestBulkImport:
    def test_sends_the_collection_and_the_uri(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client._stub.BulkImport.return_value = pb.BulkImportResponse(
                import_id="imp-1"
            )
            assert client.bulk_import("docs", "s3://bucket/vectors.npy") == "imp-1"
            req = client._stub.BulkImport.call_args.args[0]
            assert req.collection_name == "docs"
            assert req.source_uri == "s3://bucket/vectors.npy"

    def test_takes_no_format(self):
        # The server reads NumPy files only. Other files go through the
        # client-side importers.
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            with pytest.raises(TypeError):
                client.bulk_import("docs", "s3://bucket/data", format="parquet")
            client._stub.BulkImport.assert_not_called()


class TestWriteVectors:
    @pytest.mark.parametrize("method", ["insert", "upsert"])
    def test_sends_sorted_sparse_vectors(self, method):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            getattr(client, method)(
                "docs",
                [1, 2, 3],
                [[0.1, 0.2]] * 3,
                metadata=[{"tag": "a"}, {}, {}],
                sparse_vectors=[{9: 0.5, 2: 1.5}, {}],
            )
            stub = client._stub.Insert if method == "insert" else client._stub.Upsert
            first, empty, missing = stub.call_args.args[0].vectors
            assert list(first.sparse_vector.indices) == [2, 9]
            assert list(first.sparse_vector.values) == [1.5, 0.5]
            assert first.metadata.fields["tag"].string_value == "a"
            assert not empty.HasField("sparse_vector")
            assert not missing.HasField("sparse_vector")

    @pytest.mark.parametrize("method", ["insert", "upsert"])
    def test_sends_the_ttl_of_each_vector(self, method):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            getattr(client, method)("docs", [1, 2, 3], [[0.1]] * 3, ttl_seconds=[60, 0])
            stub = client._stub.Insert if method == "insert" else client._stub.Upsert
            sent = stub.call_args.args[0].vectors
            assert [v.ttl_seconds for v in sent] == [60, 0, 0]

    def test_stream_insert_splits_every_list(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client.stream_insert(
                "docs",
                [1, 2, 3, 4, 5],
                [[float(i)] for i in range(1, 6)],
                batch_size=2,
                metadata=[{"n": 1}, {"n": 2}, {"n": 3}],
                sparse_vectors=[{1: 1.0}, {}, {3: 3.0}, {4: 4.0}],
                ttl_seconds=[10, 0, 30, 40],
            )
            chunks = list(client._stub.StreamInsert.call_args.args[0])
            assert [[v.id for v in c.vectors] for c in chunks] == [[1, 2], [3, 4], [5]]
            sent = [v for c in chunks for v in c.vectors]
            assert [v.vector.values[0] for v in sent] == [1, 2, 3, 4, 5]
            assert [v.metadata.fields["n"].int_value for v in sent] == [1, 2, 3, 0, 0]
            sparse = [list(v.sparse_vector.indices) for v in sent]
            assert sparse == [[1], [], [3], [4], []]
            assert [v.ttl_seconds for v in sent] == [10, 0, 30, 40, 0]

    def test_stream_insert_refuses_fewer_vectors_than_ids(self):
        with GVDBClient("localhost:1") as client:
            client._stub = MagicMock()
            client.stream_insert("docs", [1, 2, 3], [[0.1]] * 2)
            with pytest.raises(IndexError):
                list(client._stub.StreamInsert.call_args.args[0])


class TestToProtoMetadata:
    def test_unwraps_zero_dim_scalars_and_ignores_arrays(self):
        meta = _to_proto_metadata(
            {
                "flag": _ScalarStub(True),
                "count": _ScalarStub(42),
                "score": _ScalarStub(1.5),
                "name": _ScalarStub("ok"),
                "arr": _ArrayStub(),
            }
        )
        assert meta.fields["flag"].WhichOneof("value") == "bool_value"
        assert meta.fields["flag"].bool_value is True
        assert meta.fields["count"].WhichOneof("value") == "int_value"
        assert meta.fields["count"].int_value == 42
        assert meta.fields["score"].WhichOneof("value") == "double_value"
        assert meta.fields["score"].double_value == 1.5
        assert meta.fields["name"].WhichOneof("value") == "string_value"
        assert meta.fields["name"].string_value == "ok"
        assert "arr" not in meta.fields

    def test_unwraps_numpy_scalars(self):
        np = pytest.importorskip("numpy")
        meta = _to_proto_metadata(
            {
                "i64": np.int64(99),
                "i32": np.int32(-5),
                "u64": np.uint64(7),
                "b": np.bool_(True),
                "f32": np.float32(2.5),
                "arr": np.array([1]),
            }
        )
        assert meta.fields["i64"].int_value == 99
        assert meta.fields["i32"].int_value == -5
        assert meta.fields["u64"].int_value == 7
        assert meta.fields["b"].bool_value is True
        assert meta.fields["f32"].double_value == pytest.approx(2.5)
        assert "arr" not in meta.fields


class TestCreateCollection:
    def test_sends_the_shards_and_the_copies(self):
        with patch("gvdb.client.grpc.insecure_channel"):
            client = GVDBClient("localhost:50051")
        client._stub = MagicMock()
        client.create_collection("docs", dimension=4)
        client.create_collection(
            "docs", dimension=4, num_shards=3, replication_factor=2
        )
        default, chosen = (
            call.args[0] for call in client._stub.CreateCollection.call_args_list
        )
        # The server replaces 0 with its default.
        assert (default.num_shards, default.replication_factor) == (0, 0)
        assert (chosen.num_shards, chosen.replication_factor) == (3, 2)
