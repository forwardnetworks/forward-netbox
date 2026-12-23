# Forward sends `creator: null` for a network whose creator's account was deleted.
# One such network must not stop the others being listed. The responses go through
# the real SDK client, so its own parsing of them is part of what is tested.
from types import SimpleNamespace
from unittest.mock import Mock

import httpx
from django.test import SimpleTestCase
from forward_sdk import ForwardClient as SDKForwardClient

from forward_netbox.change_control.workspace import ForwardWorkspaceApi
from forward_netbox.utilities import forward_api_impl
from forward_netbox.utilities.crypto import encrypt_secret
from forward_netbox.utilities.forward_api import ForwardClient

BASE = {"orgId": "99"}
NETWORKS = [
    {**BASE, "id": "1", "name": "Mine", "creator": "mary", "creatorId": "123"},
    {**BASE, "id": "2", "name": "Orphan", "creator": None, "creatorId": None},
    {**BASE, "id": "3", "name": "Older", "parentId": "1"},
]


def client_answering(response):
    client = ForwardClient(
        SimpleNamespace(
            url="https://null-creator.example.com",
            parameters={
                "username": "user@example.com",
                "password": encrypt_secret("secret"),
            },
        )
    )
    client._shared_read_cache_get = Mock(return_value=None)
    client._shared_read_cache_set = Mock()
    client._sdk_client = SDKForwardClient(
        "https://null-creator.example.com",
        username="user@example.com",
        password="secret",
        retries=0,
        transport=httpx.MockTransport(lambda request: response),
    )
    return client


class NullCreatorNetworkListTest(SimpleTestCase):
    def test_a_network_with_no_creator_does_not_stop_the_list(self):
        client = client_answering(httpx.Response(200, json=NETWORKS))

        networks = forward_api_impl.get_networks(client)

        self.assertEqual(
            [network["label"] for network in networks],
            ["Mine (1)", "Orphan (2)", "Older (3)"],
        )

    def test_a_workspace_is_found_in_a_list_holding_such_networks(self):
        client = client_answering(httpx.Response(200, json=NETWORKS))
        api = ForwardWorkspaceApi(SimpleNamespace(get_client=lambda: client))

        self.assertEqual(
            api.network("3"), {"id": "3", "name": "Older", "parent_id": "1"}
        )
        self.assertIsNone(api.network("9"))

    def test_a_refusal_is_still_translated(self):
        client = client_answering(httpx.Response(401, json={"message": "no"}))

        with self.assertRaises(forward_api_impl.ForwardClientError):
            forward_api_impl.get_networks(client)

    def test_an_answer_that_is_not_a_list_is_an_error_not_an_empty_list(self):
        client = client_answering(httpx.Response(200, json={"message": "nope"}))

        with self.assertRaises(forward_api_impl.ForwardSyncError):
            forward_api_impl.get_networks(client)
