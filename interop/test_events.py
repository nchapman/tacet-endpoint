import asyncio
from datetime import timedelta

from async_upnp_client.aiohttp import AiohttpNotifyServer

from controlpoint import OH_VOLUME
from peer import PeerTest


class EventTests(PeerTest):
    async def test_openhome_gena_callbacks_and_renewal(self):
        server = AiohttpNotifyServer(self.oh.requester, ('127.0.0.1', 0))
        await server.async_start_server()
        self.addAsyncCleanup(server.async_stop_server)
        handler = server.event_handler

        oh_vol = self.oh.device.service(OH_VOLUME)
        oh_events = asyncio.Queue()
        oh_vol.on_event = lambda _, changed: oh_events.put_nowait({v.name: v.value for v in changed})
        sid, duration = await handler.async_subscribe(oh_vol, timedelta(seconds=60))
        self.assertTrue(sid.startswith('uuid:'))
        self.assertEqual(duration, timedelta(seconds=60))
        initial = await asyncio.wait_for(oh_events.get(), 3)
        self.assertIn('Volume', initial)
        renewed = await handler.async_resubscribe(sid, timedelta(seconds=90))
        self.assertEqual(renewed, (sid, timedelta(seconds=90)))
        await self.oh.call(OH_VOLUME, 'SetVolume', Value=55)
        updated = await asyncio.wait_for(oh_events.get(), 3)
        self.assertEqual(updated['Volume'], 55)
        await handler.async_unsubscribe(sid)
        self.assertIsNone(handler.service_for_sid(sid))
