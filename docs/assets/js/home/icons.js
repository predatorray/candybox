// Icons that content/_index.md can name with `icon:`. Import by path so esbuild bundles only
// these, not the whole icon set.
import SortByAlphaRounded from '@mui/icons-material/SortByAlphaRounded';
import FileCopyRounded from '@mui/icons-material/FileCopyRounded';
import DeleteSweepRounded from '@mui/icons-material/DeleteSweepRounded';
import CloudSyncRounded from '@mui/icons-material/CloudSyncRounded';
import VerifiedUserRounded from '@mui/icons-material/VerifiedUserRounded';
import StorageRounded from '@mui/icons-material/StorageRounded';
import BoltRounded from '@mui/icons-material/BoltRounded';

export const featureIcons = {
  sort: SortByAlphaRounded,
  copy: FileCopyRounded,
  delete: DeleteSweepRounded,
  cloud: CloudSyncRounded,
  shield: VerifiedUserRounded,
  storage: StorageRounded,
};

export const FallbackIcon = BoltRounded;
