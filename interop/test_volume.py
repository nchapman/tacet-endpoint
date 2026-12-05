"""Volume policy can be tested before Play opens any physical device."""
import sys

from controlpoint import OH_VOLUME
from peer import PeerTest


def _nonexistent_exclusive_device():
    if sys.platform == 'darwin':
        return 'coreaudio/tacet-test-nonexistent'
    if sys.platform == 'win32':
        return 'wasapi/tacet-test-nonexistent'
    return 'alsa/hw:99,0'


class ExclusiveVolumeTests(PeerTest):
    device = _nonexistent_exclusive_device()
    extra_args = ('-exclusive',)

    async def test_exclusive_startup_uses_safe_software_gain(self):
        self.assertEqual((await self.oh.call(OH_VOLUME, 'Volume'))['Value'], 30)
        await self.oh.call(OH_VOLUME, 'SetVolume', Value=45)
        self.assertEqual((await self.oh.call(OH_VOLUME, 'Volume'))['Value'], 45)


class StartupVolumeOverrideTests(PeerTest):
    device = _nonexistent_exclusive_device()
    extra_args = ('-volume', '0', '-exclusive')

    async def test_explicit_zero_is_not_treated_as_a_missing_setting(self):
        self.assertEqual((await self.oh.call(OH_VOLUME, 'Volume'))['Value'], 0)
