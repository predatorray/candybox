import { useState } from 'react';
import AppBar from '@mui/material/AppBar';
import Box from '@mui/material/Box';
import Button from '@mui/material/Button';
import Container from '@mui/material/Container';
import Drawer from '@mui/material/Drawer';
import IconButton from '@mui/material/IconButton';
import Link from '@mui/material/Link';
import List from '@mui/material/List';
import ListItemButton from '@mui/material/ListItemButton';
import ListItemText from '@mui/material/ListItemText';
import Toolbar from '@mui/material/Toolbar';
import Tooltip from '@mui/material/Tooltip';
import Typography from '@mui/material/Typography';
import useScrollTrigger from '@mui/material/useScrollTrigger';
import CloseRounded from '@mui/icons-material/CloseRounded';
import GitHub from '@mui/icons-material/GitHub';
import MenuRounded from '@mui/icons-material/MenuRounded';
import Logo from '../Logo';

export default function NavBar({ data }) {
  const { home, rootURL, siteTitle, release } = data;
  const scrolled = useScrollTrigger({ disableHysteresis: true, threshold: 8 });
  const [open, setOpen] = useState(false);
  const getStarted = home.hero.primary;

  return (
    <AppBar
      position="fixed"
      elevation={0}
      color="transparent"
      sx={{
        transition: 'background-color .25s ease, border-color .25s ease, backdrop-filter .25s ease',
        bgcolor: scrolled ? 'rgba(7,8,12,0.72)' : 'transparent',
        backdropFilter: scrolled ? 'saturate(180%) blur(14px)' : 'none',
        borderBottom: '1px solid',
        borderColor: scrolled ? 'divider' : 'transparent',
      }}
    >
      <Container maxWidth="lg">
        <Toolbar disableGutters sx={{ minHeight: { xs: 64, md: 72 }, gap: 2 }}>
          <Link href={rootURL} color="inherit" sx={{ display: 'flex', alignItems: 'center', gap: 1.25, mr: 3 }}>
            <Logo size={30} />
            <Typography component="span" sx={{ fontWeight: 800, fontSize: '1.2rem', letterSpacing: '-0.03em' }}>
              {siteTitle}
            </Typography>
            <Box
              component="span"
              sx={{
                display: { xs: 'none', sm: 'inline-flex' },
                px: 0.9,
                py: 0.1,
                borderRadius: 1.5,
                fontSize: '0.7rem',
                fontWeight: 600,
                color: 'text.secondary',
                border: '1px solid',
                borderColor: 'divider',
              }}
            >
              v{release}
            </Box>
          </Link>

          <Box component="nav" aria-label="Main" sx={{ display: { xs: 'none', md: 'flex' }, gap: 0.5 }}>
            {home.nav.map((item) => (
              <Button key={item.label} href={item.link} color="inherit" sx={{ color: 'text.secondary', '&:hover': { color: 'text.primary', bgcolor: 'rgba(255,255,255,0.05)' } }}>
                {item.label}
              </Button>
            ))}
          </Box>

          <Box sx={{ flex: 1 }} />

          <Tooltip title="Candybox on GitHub">
            <IconButton href={home.github} aria-label="Candybox on GitHub" sx={{ color: 'text.secondary', '&:hover': { color: 'text.primary' } }}>
              <GitHub />
            </IconButton>
          </Tooltip>
          <Button variant="contained" href={getStarted.link} sx={{ display: { xs: 'none', sm: 'inline-flex' } }}>
            {getStarted.label}
          </Button>
          <IconButton aria-label="Open menu" onClick={() => setOpen(true)} sx={{ display: { md: 'none' }, color: 'text.primary' }}>
            <MenuRounded />
          </IconButton>
        </Toolbar>
      </Container>

      <Drawer
        anchor="top"
        open={open}
        onClose={() => setOpen(false)}
        PaperProps={{ sx: { bgcolor: 'rgba(10,11,16,0.96)', backdropFilter: 'blur(14px)', backgroundImage: 'none', pb: 2 } }}
      >
        <Box sx={{ display: 'flex', alignItems: 'center', px: 2, minHeight: 64 }}>
          <Logo size={28} />
          <Typography sx={{ ml: 1.25, fontWeight: 800, flex: 1 }}>{siteTitle}</Typography>
          <IconButton aria-label="Close menu" onClick={() => setOpen(false)}>
            <CloseRounded />
          </IconButton>
        </Box>
        <List>
          {home.nav.map((item) => (
            <ListItemButton key={item.label} component="a" href={item.link} sx={{ px: 3 }}>
              <ListItemText primary={item.label} primaryTypographyProps={{ fontWeight: 600 }} />
            </ListItemButton>
          ))}
        </List>
        <Box sx={{ px: 3, pt: 1 }}>
          <Button fullWidth variant="contained" size="large" href={getStarted.link}>
            {getStarted.label}
          </Button>
        </Box>
      </Drawer>
    </AppBar>
  );
}
