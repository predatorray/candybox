import Box from '@mui/material/Box';
import Button from '@mui/material/Button';
import Stack from '@mui/material/Stack';
import Typography from '@mui/material/Typography';
import ArrowForwardRounded from '@mui/icons-material/ArrowForwardRounded';
import { Backdrop, Section } from '../components';
import { candy } from '../theme';

export default function Cta({ data }) {
  const { cta } = data.home;
  return (
    <Section id="get-started" sx={{ pt: { xs: 4, md: 6 } }}>
      <Box
        sx={{
          position: 'relative',
          overflow: 'hidden',
          borderRadius: 6,
          px: { xs: 3, md: 8 },
          py: { xs: 7, md: 9 },
          textAlign: 'center',
          background: `linear-gradient(120deg, #2a1f6e 0%, #4b2a8a 35%, #8a2f6b 75%, #9a4a2f 100%)`,
          border: '1px solid rgba(255,255,255,0.12)',
          boxShadow: `0 40px 120px -50px ${candy.pink}`,
        }}
      >
        <Backdrop glows={false} />
        <Box sx={{ position: 'relative' }}>
          <Typography variant="h2" sx={{ fontSize: { xs: '2rem', md: '3rem' }, color: '#fff' }}>
            {cta.title}
          </Typography>
          <Typography sx={{ mt: 2, color: 'rgba(255,255,255,0.78)', fontSize: { xs: '1rem', md: '1.15rem' } }}>{cta.subtitle}</Typography>
          <Stack direction={{ xs: 'column', sm: 'row' }} spacing={1.5} justifyContent="center" sx={{ mt: 5 }}>
            <Button
              size="large"
              href={cta.primary.link}
              endIcon={<ArrowForwardRounded />}
              sx={{ bgcolor: '#fff', color: '#1a1030', '&:hover': { bgcolor: 'rgba(255,255,255,0.88)' } }}
            >
              {cta.primary.label}
            </Button>
            <Button size="large" variant="outlined" href={cta.secondary.link}>
              {cta.secondary.label}
            </Button>
          </Stack>
        </Box>
      </Box>
    </Section>
  );
}
