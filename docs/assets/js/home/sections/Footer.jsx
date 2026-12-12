import Box from '@mui/material/Box';
import Container from '@mui/material/Container';
import Grid from '@mui/material/Grid2';
import IconButton from '@mui/material/IconButton';
import Link from '@mui/material/Link';
import Typography from '@mui/material/Typography';
import GitHub from '@mui/icons-material/GitHub';
import Logo from '../Logo';

export default function Footer({ data }) {
  const { home, siteTitle, rootURL, year } = data;
  const { footer } = home;
  return (
    <Box component="footer" sx={{ borderTop: '1px solid', borderColor: 'divider', pt: { xs: 8, md: 10 }, pb: 5 }}>
      <Container maxWidth="lg">
        <Grid container spacing={{ xs: 5, md: 4 }}>
          <Grid size={{ xs: 12, md: 4 }}>
            <Link href={rootURL} color="inherit" sx={{ display: 'inline-flex', alignItems: 'center', gap: 1.25 }}>
              <Logo size={30} />
              <Typography component="span" sx={{ fontWeight: 800, fontSize: '1.2rem', letterSpacing: '-0.03em' }}>
                {siteTitle}
              </Typography>
            </Link>
            <Typography sx={{ mt: 2, color: 'text.secondary', maxWidth: 320, lineHeight: 1.7, fontSize: '0.95rem' }}>{footer.tagline}</Typography>
            <IconButton href={home.github} aria-label="Candybox on GitHub" sx={{ mt: 2, ml: -1, color: 'text.secondary', '&:hover': { color: 'text.primary' } }}>
              <GitHub />
            </IconButton>
          </Grid>
          {footer.columns.map((col) => (
            <Grid key={col.title} size={{ xs: 6, sm: 4, md: col.links.length > 4 ? 3 : 2.5 }}>
              <Typography variant="overline" component="h2" sx={{ color: 'text.primary', fontSize: '0.72rem' }}>
                {col.title}
              </Typography>
              <Box component="ul" sx={{ listStyle: 'none', p: 0, m: 0, mt: 1.5 }}>
                {col.links.map((l) => (
                  <Box component="li" key={l.label} sx={{ py: 0.6 }}>
                    <Link href={l.link} sx={{ color: 'text.secondary', fontSize: '0.92rem', '&:hover': { color: 'text.primary' } }}>
                      {l.label}
                    </Link>
                  </Box>
                ))}
              </Box>
            </Grid>
          ))}
        </Grid>
        <Box sx={{ mt: { xs: 6, md: 8 }, pt: 3, borderTop: '1px solid', borderColor: 'divider', display: 'flex', flexDirection: { xs: 'column', md: 'row' }, gap: 2, justifyContent: 'space-between' }}>
          <Typography sx={{ color: 'text.secondary', fontSize: '0.85rem' }}>
            © {year} the Candybox authors. Licensed under the Apache License 2.0.
          </Typography>
          <Typography sx={{ color: 'rgba(154,161,178,0.7)', fontSize: '0.78rem', maxWidth: 620, lineHeight: 1.6 }}>{footer.legal}</Typography>
        </Box>
      </Container>
    </Box>
  );
}
