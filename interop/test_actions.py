"""Black-box SOAP action coverage for OpenHome Media."""
import asyncio

from async_upnp_client.exceptions import UpnpActionResponseError

from controlpoint import (
    OH_INFO,
    OH_PLAYLIST,
    OH_PRODUCT,
    OH_RECEIVER,
    OH_SENDER,
    OH_TIME,
    OH_VOLUME,
)
from peer import PeerTest

DIDL = ('<DIDL-Lite xmlns="urn:schemas-upnp-org:metadata-1-0/DIDL-Lite/" '
        'xmlns:dc="http://purl.org/dc/elements/1.1/"><item id="1" parentID="0" restricted="1">'
        '<dc:title>Water &amp; Light</dc:title></item></DIDL-Lite>')


class ActionTests(PeerTest):
    async def test_openhome_services(self):
        self.assertEqual(
            set(self.oh.inventory()),
            {OH_PRODUCT, OH_PLAYLIST, OH_INFO, OH_TIME, OH_VOLUME, OH_RECEIVER, OH_SENDER},
        )
        # Product
        product = await self.oh.call(OH_PRODUCT, 'Product')
        self.assertTrue(product['Name'])
        source_count = (await self.oh.call(OH_PRODUCT, 'SourceCount'))['Value']
        self.assertEqual(source_count, 2)

        # Volume
        await self.oh.call(OH_VOLUME, 'SetVolume', Value=41)
        self.assertEqual((await self.oh.call(OH_VOLUME, 'Volume'))['Value'], 41)
        await self.oh.call(OH_VOLUME, 'VolumeInc')
        self.assertEqual((await self.oh.call(OH_VOLUME, 'Volume'))['Value'], 42)
        await self.oh.call(OH_VOLUME, 'SetMute', Value=True)
        self.assertIs((await self.oh.call(OH_VOLUME, 'Mute'))['Value'], True)
        await self.oh.call(OH_VOLUME, 'SetMute', Value=False)

        # Playlist + Info + Time
        uri = await self.serve_audio()
        inserted = await self.oh.call(OH_PLAYLIST, 'Insert', AfterId=0, Uri=uri, Metadata=DIDL)
        track_id = inserted['NewId']
        read = await self.oh.call(OH_PLAYLIST, 'Read', Id=track_id)
        self.assertEqual((read['Uri'], read['Metadata']), (uri, DIDL))
        await self.oh.call(OH_PLAYLIST, 'Play')
        async with asyncio.timeout(5):
            while (await self.oh.call(OH_PLAYLIST, 'TransportState'))['Value'] != 'Playing':
                await asyncio.sleep(0.03)
        self.assertIs((await self.oh.call(OH_SENDER, 'Audio'))['Value'], True)
        details = await self.oh.call(OH_INFO, 'Details')
        self.assertEqual(details['SampleRate'], 8000)
        self.assertEqual(details['CodecName'], 'PCM')
        self.assertIs(details['Lossless'], True)
        time_info = await self.oh.call(OH_TIME, 'Time')
        self.assertGreaterEqual(time_info['Duration'], 11)
        await self.oh.call(OH_PLAYLIST, 'Pause')
        self.assertEqual((await self.oh.call(OH_PLAYLIST, 'TransportState'))['Value'], 'Paused')
        await self.oh.call(OH_PLAYLIST, 'SeekSecondAbsolute', Value=4)
        self.assertEqual((await self.oh.call(OH_TIME, 'Time'))['Seconds'], 4)
        await self.oh.call(OH_PLAYLIST, 'Stop')
        self.assertEqual((await self.oh.call(OH_PLAYLIST, 'TransportState'))['Value'], 'Stopped')

        # Sender & Receiver baseline queries
        sender_status = await self.oh.call(OH_SENDER, 'Status')
        self.assertEqual(sender_status['Value'], 'Enabled')
        rx_state = await self.oh.call(OH_RECEIVER, 'TransportState')
        self.assertEqual(rx_state['Value'], 'Stopped')

    async def test_playlist_protocol_info(self):
        protocols = await self.oh.call(OH_PLAYLIST, 'ProtocolInfo')
        sinks = set(protocols['Value'].split(','))
        for mime in ('audio/flac', 'audio/x-flac', 'audio/wav', 'audio/aiff', 'audio/mpeg',
                     'audio/aac', 'audio/mp4', 'audio/x-m4a', 'audio/alac', 'audio/ogg',
                     'audio/opus', 'audio/webm'):
            self.assertIn(f'http-get:*:{mime}:*', sinks)
        for unsupported in ('audio/L16', 'audio/dsf', 'audio/wavpack', 'audio/x-ape', 'audio/x-ms-wma'):
            self.assertNotIn(f'http-get:*:{unsupported}:*', sinks)

    async def test_soap_fault_codes(self):
        for code, urn, name, args in [
            (801, OH_PRODUCT, 'SetSourceIndex', dict(Value=2)),
            (803, OH_PLAYLIST, 'SeekSecondAbsolute', dict(Value=4)),
            (402, OH_PLAYLIST, 'Insert', dict(AfterId=0, Uri='file:///local.wav', Metadata='')),
        ]:
            with self.subTest(action=name):
                with self.assertRaises(UpnpActionResponseError) as caught:
                    await self.oh.call(urn, name, **args)
                self.assertEqual((caught.exception.status, caught.exception.error_code), (500, code))
