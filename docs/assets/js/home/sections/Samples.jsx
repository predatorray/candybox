import { useState } from 'react';
import Box from '@mui/material/Box';
import Button from '@mui/material/Button';
import Grid from '@mui/material/Grid2';
import Tab from '@mui/material/Tab';
import Tabs from '@mui/material/Tabs';
import ArrowForwardRounded from '@mui/icons-material/ArrowForwardRounded';
import { CodeBlock, CodeWindow, CopyButton, Section, SectionHeader } from '../components';

export default function Samples({ data }) {
  const { samples } = data.home;
  const [tab, setTab] = useState(0);
  const current = samples.items[tab];
  return (
    <Section id="quick-start" sx={{ borderTop: '1px solid', borderColor: 'divider' }}>
      <Grid container spacing={{ xs: 6, md: 8 }} alignItems="center">
        <Grid size={{ xs: 12, md: 5 }}>
          <SectionHeader align="left" eyebrow={samples.eyebrow} title={samples.title} subtitle={samples.subtitle} sx={{ mb: 4 }} />
          <Button href={samples.link.link} variant="contained" endIcon={<ArrowForwardRounded />}>
            {samples.link.label}
          </Button>
        </Grid>
        <Grid size={{ xs: 12, md: 7 }}>
          <CodeWindow
            toolbar={
              <Tabs
                value={tab}
                onChange={(_, v) => setTab(v)}
                variant="scrollable"
                scrollButtons={false}
                aria-label="Code samples"
                sx={{ minHeight: 44, '& .MuiTabs-indicator': { height: 2, borderRadius: 1 } }}
              >
                {samples.items.map((s) => (
                  <Tab key={s.label} label={s.label} />
                ))}
              </Tabs>
            }
            actions={<CopyButton text={current.code.replace(/\n$/, '')} />}
          >
            <Box role="tabpanel" sx={{ minHeight: { md: 230 } }}>
              <CodeBlock code={current.code} />
            </Box>
          </CodeWindow>
        </Grid>
      </Grid>
    </Section>
  );
}
