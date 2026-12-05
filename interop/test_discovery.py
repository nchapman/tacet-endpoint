import os
import unittest
from urllib.parse import urlsplit

from async_upnp_client.search import async_search

from controlpoint import ControlPoint, OH_PRODUCT
from peer import PeerTest


@unittest.skipUnless(
    os.getenv('TACET_ENDPOINT_TEST_SSDP') == '1',
    'requires multicast-capable loopback',
)
class DiscoveryTests(PeerTest):
    multicast = True

    async def test_search_to_description_to_control(self):
        origin = urlsplit(self.openhome_location).netloc
        found = []

        async def response(headers):
            # Include all paths on this endpoint, not just the expected description URL.
            if urlsplit(headers.get('location', '')).netloc == origin:
                found.append(headers)

        await async_search(response, timeout=1, search_target='ssdp:all', source=('127.0.0.1', 0))
        udn = self.oh.device.udn
        expected = {'upnp:rootdevice', udn, 'urn:av-openhome-org:device:Source:1', *self.oh.inventory()}
        self.assertEqual({h['st'] for h in found}, expected)
        self.assertEqual({h['location'] for h in found}, {self.openhome_location})
        for headers in found:
            st = headers['st']
            self.assertEqual(headers['usn'], udn if st == udn else f'{udn}::{st}')
        peer = await ControlPoint.connect(found[0]['location'], self.oh.requester)
        self.assertTrue((await peer.call(OH_PRODUCT, 'Product'))['Name'])
