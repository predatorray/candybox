import Box from '@mui/material/Box';
import Container from '@mui/material/Container';
import Grid from '@mui/material/Grid2';
import Typography from '@mui/material/Typography';
import { GradientText } from '../components';
import { fontMono } from '../theme';

/** "Built on" wordmark strip followed by a stats band. */
export default function Proof({ data }) {
  const { builton, stats } = data.home;
  return (
    <Box component="section" aria-label="Foundations" sx={{ position: 'relative' }}>
      <Container maxWidth="lg">
        <Typography variant="overline" component="p" sx={{ textAlign: 'center', color: 'text.secondary', mb: 3 }}>
          {builton.title}
        </Typography>
        <Box sx={{ display: 'flex', flexWrap: 'wrap', justifyContent: 'center', columnGap: { xs: 4, md: 6 }, rowGap: 2 }}>
          {builton.items.map((item) => (
            <Typography
              key={item}
              sx={{
                fontWeight: 700,
                fontSize: { xs: '1rem', md: '1.15rem' },
                letterSpacing: '-0.02em',
                color: 'rgba(238,240,246,0.42)',
                transition: 'color .2s ease',
                '&:hover': { color: 'text.primary' },
              }}
            >
              {item}
            </Typography>
          ))}
        </Box>

        <Box
          sx={{
            mt: { xs: 8, md: 10 },
            borderRadius: 5,
            border: '1px solid',
            borderColor: 'divider',
            background: 'linear-gradient(180deg, rgba(255,255,255,0.035), rgba(255,255,255,0.01))',
            overflow: 'hidden',
          }}
        >
          <Grid container>
            {stats.map((stat, i) => (
              <Grid
                key={stat.label}
                size={{ xs: 6, md: 3 }}
                sx={{
                  p: { xs: 3, md: 4 },
                  borderLeft: { md: i > 0 ? '1px solid rgba(255,255,255,0.08)' : 'none' },
                  borderTop: { xs: i > 1 ? '1px solid rgba(255,255,255,0.08)' : 'none', md: 'none' },
                  borderRight: { xs: i % 2 === 0 ? '1px solid rgba(255,255,255,0.08)' : 'none', md: 'none' },
                }}
              >
                <Typography sx={{ fontWeight: 800, fontSize: { xs: '2rem', md: '2.6rem' }, letterSpacing: '-0.04em', lineHeight: 1.1 }}>
                  <GradientText sx={stat.mono ? { fontFamily: fontMono } : undefined}>{stat.value}</GradientText>
                </Typography>
                <Typography sx={{ mt: 1, color: 'text.secondary', fontSize: '0.92rem', lineHeight: 1.5 }}>{stat.label}</Typography>
              </Grid>
            ))}
          </Grid>
        </Box>
      </Container>
    </Box>
  );
}
