import Box from '@mui/material/Box';
import Button from '@mui/material/Button';
import Grid from '@mui/material/Grid2';
import Typography from '@mui/material/Typography';
import { alpha } from '@mui/material/styles';
import ArrowForwardRounded from '@mui/icons-material/ArrowForwardRounded';
import { Section, SectionHeader } from '../components';
import { candy, candyCycle, fontMono } from '../theme';

function Steps({ steps }) {
  return (
    <Box component="ol" sx={{ listStyle: 'none', p: 0, m: 0, position: 'relative' }}>
      {steps.map((step, i) => (
        <Box component="li" key={step.title} sx={{ display: 'flex', gap: 2.5, pb: i < steps.length - 1 ? 3.5 : 0, position: 'relative' }}>
          {i < steps.length - 1 && (
            <Box aria-hidden sx={{ position: 'absolute', left: 17, top: 40, bottom: 4, width: '2px', background: `linear-gradient(${alpha(candyCycle[i], 0.6)}, ${alpha(candyCycle[i + 1], 0.15)})` }} />
          )}
          <Box
            sx={{
              flexShrink: 0,
              width: 36,
              height: 36,
              borderRadius: '50%',
              display: 'grid',
              placeItems: 'center',
              fontWeight: 700,
              fontSize: '0.9rem',
              color: candyCycle[i % candyCycle.length],
              border: `1px solid ${alpha(candyCycle[i % candyCycle.length], 0.5)}`,
              bgcolor: alpha(candyCycle[i % candyCycle.length], 0.1),
            }}
          >
            {i + 1}
          </Box>
          <Box>
            <Typography variant="h6" component="h3" sx={{ fontSize: '1.05rem', lineHeight: 1.4, pt: 0.75 }}>
              {step.title}
            </Typography>
            <Typography sx={{ mt: 0.75, color: 'text.secondary', lineHeight: 1.7 }}>{step.text}</Typography>
          </Box>
        </Box>
      ))}
    </Box>
  );
}

function Connector() {
  return (
    <Box aria-hidden sx={{ display: 'flex', justifyContent: 'center', height: 28, position: 'relative' }}>
      <Box sx={{ width: '2px', height: '100%', background: `repeating-linear-gradient(${alpha(candy.violet, 0.7)} 0 4px, transparent 4px 8px)`, backgroundSize: '2px 16px', animation: 'cbx-flow 1s linear infinite' }} />
    </Box>
  );
}

function Diagram({ layers, foundations }) {
  return (
    <Box
      role="img"
      aria-label="Candybox architecture: clients, access layer, Candybox nodes, on Apache BookKeeper and Apache ZooKeeper"
      sx={{
        p: { xs: 2, sm: 3 },
        borderRadius: 5,
        border: '1px solid',
        borderColor: 'divider',
        background: 'radial-gradient(120% 80% at 50% 0%, rgba(124,108,255,0.10), rgba(255,255,255,0.015) 60%)',
      }}
    >
      {layers.map((layer, i) => (
        <Box key={layer.name}>
          {i > 0 && <Connector />}
          <Box sx={{ borderRadius: 3, border: '1px solid rgba(255,255,255,0.08)', bgcolor: 'rgba(12,13,19,0.7)', p: 2 }}>
            <Typography sx={{ fontFamily: fontMono, fontSize: '0.72rem', letterSpacing: '0.08em', textTransform: 'uppercase', color: candyCycle[i % candyCycle.length], mb: 1.25 }}>
              {layer.name}
            </Typography>
            <Box sx={{ display: 'flex', flexWrap: 'wrap', gap: 1 }}>
              {layer.items.map((item) => (
                <Box
                  key={item}
                  sx={{
                    flex: '1 1 auto',
                    textAlign: 'center',
                    px: 1.5,
                    py: 1,
                    borderRadius: 2,
                    fontSize: '0.85rem',
                    fontWeight: 500,
                    bgcolor: 'rgba(255,255,255,0.04)',
                    border: '1px solid rgba(255,255,255,0.07)',
                  }}
                >
                  {item}
                </Box>
              ))}
            </Box>
          </Box>
        </Box>
      ))}
      <Connector />
      <Grid container spacing={1.5}>
        {foundations.map((f, i) => {
          const color = i === 0 ? candy.teal : candy.yellow;
          return (
            <Grid key={f.name} size={{ xs: 12, sm: 6 }}>
              <Box sx={{ height: '100%', borderRadius: 3, p: 2, border: `1px solid ${alpha(color, 0.35)}`, background: `linear-gradient(160deg, ${alpha(color, 0.14)}, ${alpha(color, 0.03)})` }}>
                <Typography sx={{ fontWeight: 700, color }}>{f.name}</Typography>
                <Typography sx={{ mt: 0.5, fontSize: '0.85rem', color: 'text.secondary', lineHeight: 1.6 }}>{f.text}</Typography>
              </Box>
            </Grid>
          );
        })}
      </Grid>
    </Box>
  );
}

export default function Architecture({ data }) {
  const { architecture } = data.home;
  return (
    <Section id="architecture" sx={{ borderTop: '1px solid', borderColor: 'divider', background: 'linear-gradient(180deg, rgba(124,108,255,0.035), transparent 40%)' }}>
      <Grid container spacing={{ xs: 6, md: 10 }} alignItems="center">
        <Grid size={{ xs: 12, md: 6 }}>
          <SectionHeader align="left" eyebrow={architecture.eyebrow} title={architecture.title} subtitle={architecture.subtitle} sx={{ mb: 5 }} />
          <Steps steps={architecture.steps} />
          <Button href={architecture.link.link} variant="outlined" endIcon={<ArrowForwardRounded />} sx={{ mt: 5 }}>
            {architecture.link.label}
          </Button>
        </Grid>
        <Grid size={{ xs: 12, md: 6 }}>
          <Diagram layers={architecture.layers} foundations={architecture.foundations} />
        </Grid>
      </Grid>
    </Section>
  );
}
