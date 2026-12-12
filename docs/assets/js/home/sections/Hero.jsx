import Box from '@mui/material/Box';
import Button from '@mui/material/Button';
import Chip from '@mui/material/Chip';
import Container from '@mui/material/Container';
import Grid from '@mui/material/Grid2';
import Link from '@mui/material/Link';
import Stack from '@mui/material/Stack';
import Typography from '@mui/material/Typography';
import { alpha } from '@mui/material/styles';
import ArrowForwardRounded from '@mui/icons-material/ArrowForwardRounded';
import CheckCircleRounded from '@mui/icons-material/CheckCircleRounded';
import GitHub from '@mui/icons-material/GitHub';
import { Backdrop, CodeWindow, CopyButton, GradientText, codeLineSx } from '../components';
import { candy } from '../theme';

const lineColor = { cmd: '#eef0f6', out: '#8a90a2', comment: '#6b7286' };

function Terminal({ terminal }) {
  const commands = terminal.lines.filter((l) => l.kind === 'cmd').map((l) => l.text).join('\n');
  return (
    <CodeWindow title={terminal.title} actions={<CopyButton text={commands} />}>
      <Box component="pre" sx={{ m: 0, p: { xs: 2, sm: 3 }, overflowX: 'auto', ...codeLineSx }}>
        <code>
          {terminal.lines.map((line, i) => (
            <Box
              component="span"
              key={i}
              sx={{
                display: 'block',
                color: lineColor[line.kind] || lineColor.cmd,
                fontStyle: line.kind === 'comment' ? 'italic' : 'normal',
                mt: line.kind === 'comment' && i > 0 ? 1.25 : 0,
                opacity: 0,
                animation: 'cbx-line .45s ease forwards',
                animationDelay: `${0.25 + i * 0.12}s`,
              }}
            >
              {line.kind === 'cmd' && (
                <Box component="span" sx={{ color: candy.teal, userSelect: 'none' }}>
                  ${' '}
                </Box>
              )}
              {line.text}
            </Box>
          ))}
          <Box
            component="span"
            aria-hidden
            sx={{ display: 'inline-block', width: '0.55em', height: '1.1em', verticalAlign: 'text-bottom', bgcolor: candy.teal, animation: 'cbx-blink 1.1s steps(1) infinite' }}
          />
        </code>
      </Box>
    </CodeWindow>
  );
}

export default function Hero({ data }) {
  const { hero } = data.home;
  const external = (href) => /^https?:/.test(href);
  return (
    <Box component="header" sx={{ position: 'relative', pt: { xs: 16, md: 20 }, pb: { xs: 10, md: 14 }, overflow: 'hidden' }}>
      <Backdrop />
      <Container maxWidth="lg" sx={{ position: 'relative' }}>
        <Grid container spacing={{ xs: 8, md: 6 }} alignItems="center">
          <Grid size={{ xs: 12, md: 7 }}>
            {hero.announcement && (
              <Link href={hero.announcement.link} sx={{ display: 'inline-flex', mb: 3.5 }}>
                <Chip
                  clickable
                  label={
                    <Box component="span" sx={{ display: 'inline-flex', alignItems: 'center', gap: 1 }}>
                      <Box component="span" sx={{ px: 1, py: 0.1, borderRadius: 99, bgcolor: alpha(candy.violet, 0.25), color: '#cfc5ff', fontSize: '0.72rem', fontWeight: 700 }}>
                        {hero.announcement.badge}
                      </Box>
                      {hero.announcement.text}
                      <ArrowForwardRounded sx={{ fontSize: 16 }} />
                    </Box>
                  }
                  sx={{
                    height: 34,
                    pl: 0.25,
                    borderRadius: 99,
                    color: 'text.primary',
                    fontWeight: 500,
                    bgcolor: 'rgba(255,255,255,0.04)',
                    border: '1px solid rgba(255,255,255,0.1)',
                    backdropFilter: 'blur(6px)',
                    '&:hover': { bgcolor: 'rgba(255,255,255,0.08)' },
                  }}
                />
              </Link>
            )}
            <Typography variant="h1" sx={{ fontSize: { xs: '2.6rem', sm: '3.5rem', lg: '4.25rem' } }}>
              {hero.title}
              <br />
              <GradientText>{hero.highlight}</GradientText>
            </Typography>
            <Typography sx={{ mt: 3, color: 'text.secondary', fontSize: { xs: '1.05rem', md: '1.2rem' }, lineHeight: 1.7, maxWidth: 560 }}>
              {hero.subtitle}
            </Typography>
            <Stack direction={{ xs: 'column', sm: 'row' }} spacing={1.5} sx={{ mt: 5 }}>
              <Button variant="contained" size="large" href={hero.primary.link} endIcon={<ArrowForwardRounded />}>
                {hero.primary.label}
              </Button>
              <Button
                variant="outlined"
                size="large"
                href={hero.secondary.link}
                startIcon={external(hero.secondary.link) ? <GitHub /> : null}
              >
                {hero.secondary.label}
              </Button>
            </Stack>
            <Stack direction="row" useFlexGap flexWrap="wrap" spacing={2.5} sx={{ mt: 4 }}>
              {hero.facts.map((fact) => (
                <Box key={fact} sx={{ display: 'inline-flex', alignItems: 'center', gap: 0.75, color: 'text.secondary', fontSize: '0.875rem' }}>
                  <CheckCircleRounded sx={{ fontSize: 16, color: candy.teal }} />
                  {fact}
                </Box>
              ))}
            </Stack>
          </Grid>
          <Grid size={{ xs: 12, md: 5 }}>
            <Box sx={{ transform: { md: 'perspective(1600px) rotateY(-6deg) rotateX(2deg)' }, transition: 'transform .6s ease', '&:hover': { transform: 'none' } }}>
              <Terminal terminal={hero.terminal} />
            </Box>
          </Grid>
        </Grid>
      </Container>
    </Box>
  );
}
