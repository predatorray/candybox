import Box from '@mui/material/Box';
import Card from '@mui/material/Card';
import CardActionArea from '@mui/material/CardActionArea';
import Grid from '@mui/material/Grid2';
import Typography from '@mui/material/Typography';
import { alpha } from '@mui/material/styles';
import ArrowForwardRounded from '@mui/icons-material/ArrowForwardRounded';
import { Section, SectionHeader } from '../components';
import { FallbackIcon, featureIcons } from '../icons';
import { candyCycle } from '../theme';

function FeatureCard({ item, color }) {
  const Icon = featureIcons[item.icon] || FallbackIcon;
  return (
    <Card
      elevation={0}
      sx={{
        height: '100%',
        borderRadius: 4,
        bgcolor: 'rgba(255,255,255,0.025)',
        border: '1px solid',
        borderColor: 'divider',
        backgroundImage: 'none',
        transition: 'transform .25s ease, border-color .25s ease, background-color .25s ease, box-shadow .25s ease',
        '&:hover': {
          transform: 'translateY(-4px)',
          borderColor: alpha(color, 0.45),
          bgcolor: alpha(color, 0.045),
          boxShadow: `0 24px 60px -30px ${alpha(color, 0.6)}`,
        },
        '&:hover .cbx-more': { gap: 1.25, color: color },
      }}
    >
      <CardActionArea href={item.link} sx={{ height: '100%', p: { xs: 3, md: 3.5 }, display: 'flex', flexDirection: 'column', alignItems: 'flex-start' }}>
        <Box
          sx={{
            width: 48,
            height: 48,
            borderRadius: 3,
            display: 'grid',
            placeItems: 'center',
            color,
            background: `linear-gradient(145deg, ${alpha(color, 0.22)}, ${alpha(color, 0.06)})`,
            border: `1px solid ${alpha(color, 0.3)}`,
            mb: 3,
          }}
        >
          <Icon />
        </Box>
        <Typography variant="h6" component="h3" sx={{ fontSize: '1.15rem' }}>
          {item.title}
        </Typography>
        <Typography sx={{ mt: 1.25, color: 'text.secondary', lineHeight: 1.7, flex: 1 }}>{item.text}</Typography>
        <Box
          className="cbx-more"
          sx={{ mt: 3, display: 'inline-flex', alignItems: 'center', gap: 0.75, fontWeight: 600, fontSize: '0.9rem', color: 'text.primary', transition: 'gap .2s ease, color .2s ease' }}
        >
          Learn more <ArrowForwardRounded sx={{ fontSize: 18 }} />
        </Box>
      </CardActionArea>
    </Card>
  );
}

export default function Features({ data }) {
  const { features } = data.home;
  return (
    <Section id="features">
      <SectionHeader eyebrow={features.eyebrow} title={features.title} subtitle={features.subtitle} />
      <Grid container spacing={2.5}>
        {features.items.map((item, i) => (
          <Grid key={item.title} size={{ xs: 12, sm: 6, md: 4 }}>
            <FeatureCard item={item} color={candyCycle[i % candyCycle.length]} />
          </Grid>
        ))}
      </Grid>
    </Section>
  );
}
