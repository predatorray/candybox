import { useState } from 'react';
import Box from '@mui/material/Box';
import Container from '@mui/material/Container';
import IconButton from '@mui/material/IconButton';
import Tooltip from '@mui/material/Tooltip';
import Typography from '@mui/material/Typography';
import { alpha } from '@mui/material/styles';
import CheckRounded from '@mui/icons-material/CheckRounded';
import ContentCopyRounded from '@mui/icons-material/ContentCopyRounded';
import { brandGradient, candy, fontMono } from './theme';

export function GradientText({ children, sx }) {
  return (
    <Box
      component="span"
      sx={{
        backgroundImage: brandGradient,
        backgroundClip: 'text',
        WebkitBackgroundClip: 'text',
        color: 'transparent',
        WebkitTextFillColor: 'transparent',
        ...sx,
      }}
    >
      {children}
    </Box>
  );
}

export function Section({ id, children, sx }) {
  return (
    <Box component="section" id={id} sx={{ position: 'relative', py: { xs: 10, md: 14 }, ...sx }}>
      <Container maxWidth="lg" sx={{ position: 'relative' }}>
        {children}
      </Container>
    </Box>
  );
}

export function SectionHeader({ eyebrow, title, subtitle, align = 'center', sx }) {
  const centered = align === 'center';
  return (
    <Box sx={{ textAlign: align, maxWidth: centered ? 760 : 560, mx: centered ? 'auto' : 0, mb: { xs: 6, md: 8 }, ...sx }}>
      {eyebrow && (
        <Typography variant="overline" component="p" sx={{ color: 'primary.main', mb: 1.5 }}>
          {eyebrow}
        </Typography>
      )}
      <Typography variant="h2" sx={{ fontSize: { xs: '2rem', sm: '2.5rem', md: '3rem' } }}>
        {title}
      </Typography>
      {subtitle && (
        <Typography sx={{ mt: 2.5, color: 'text.secondary', fontSize: { xs: '1rem', md: '1.125rem' }, lineHeight: 1.7 }}>
          {subtitle}
        </Typography>
      )}
    </Box>
  );
}

/** Dotted grid plus soft candy-coloured glows, used behind the hero and the CTA. */
export function Backdrop({ glows = true, sx }) {
  const blob = (color, extra) => ({
    position: 'absolute',
    borderRadius: '50%',
    filter: 'blur(90px)',
    opacity: 0.35,
    background: color,
    animation: 'cbx-float 18s ease-in-out infinite',
    ...extra,
  });
  return (
    <Box aria-hidden sx={{ position: 'absolute', inset: 0, overflow: 'hidden', pointerEvents: 'none', ...sx }}>
      <Box
        sx={{
          position: 'absolute',
          inset: 0,
          backgroundImage: 'radial-gradient(rgba(255,255,255,0.10) 1px, transparent 1px)',
          backgroundSize: '24px 24px',
          maskImage: 'radial-gradient(ellipse 75% 65% at 50% 35%, #000 25%, transparent 75%)',
          WebkitMaskImage: 'radial-gradient(ellipse 75% 65% at 50% 35%, #000 25%, transparent 75%)',
        }}
      />
      {glows && (
        <>
          <Box sx={blob(candy.violet, { width: 520, height: 520, top: -160, left: '-8%' })} />
          <Box sx={blob(candy.pink, { width: 460, height: 460, top: -60, right: '-6%', animationDelay: '-6s', opacity: 0.28 })} />
          <Box sx={blob(candy.teal, { width: 380, height: 380, bottom: -200, left: '35%', animationDelay: '-12s', opacity: 0.18 })} />
        </>
      )}
    </Box>
  );
}

export function CopyButton({ text, sx }) {
  const [copied, setCopied] = useState(false);
  const copy = async () => {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(true);
      setTimeout(() => setCopied(false), 1600);
    } catch {
      // Clipboard access can be denied (e.g. insecure context); nothing useful to do.
    }
  };
  return (
    <Tooltip title={copied ? 'Copied' : 'Copy'}>
      <IconButton size="small" onClick={copy} aria-label="Copy to clipboard" sx={{ color: 'text.secondary', ...sx }}>
        {copied ? <CheckRounded fontSize="small" sx={{ color: candy.teal }} /> : <ContentCopyRounded fontSize="small" />}
      </IconButton>
    </Tooltip>
  );
}

/** A macOS-style window frame with a gradient hairline border. */
export function CodeWindow({ title, toolbar, actions, children, sx }) {
  return (
    <Box
      sx={{
        p: '1px',
        borderRadius: 4,
        backgroundImage: `linear-gradient(160deg, ${alpha(candy.violet, 0.7)}, rgba(255,255,255,0.06) 40%, ${alpha(candy.pink, 0.5)})`,
        boxShadow: `0 40px 120px -40px ${alpha(candy.violet, 0.55)}, 0 0 0 1px rgba(0,0,0,0.4)`,
        ...sx,
      }}
    >
      <Box sx={{ borderRadius: '15px', bgcolor: 'rgba(12,13,19,0.92)', backdropFilter: 'blur(12px)', overflow: 'hidden' }}>
        <Box
          sx={{
            display: 'flex',
            alignItems: 'center',
            gap: 1.5,
            px: 2,
            minHeight: 44,
            borderBottom: '1px solid rgba(255,255,255,0.06)',
            bgcolor: 'rgba(255,255,255,0.02)',
          }}
        >
          <Box sx={{ display: 'flex', gap: 0.75 }} aria-hidden>
            {['#ff5f57', '#febc2e', '#28c840'].map((c) => (
              <Box key={c} sx={{ width: 11, height: 11, borderRadius: '50%', bgcolor: c, opacity: 0.85 }} />
            ))}
          </Box>
          {title && (
            <Typography variant="caption" sx={{ color: 'text.secondary', fontFamily: fontMono, flex: 1, textAlign: 'center' }}>
              {title}
            </Typography>
          )}
          {toolbar && <Box sx={{ flex: 1, minWidth: 0 }}>{toolbar}</Box>}
          {actions}
        </Box>
        {children}
      </Box>
    </Box>
  );
}

const codeLineSx = {
  fontFamily: fontMono,
  fontVariantLigatures: 'none',
  fontSize: { xs: '0.78rem', sm: '0.85rem' },
  lineHeight: 1.85,
  whiteSpace: 'pre',
};

/** Minimal highlighting: shell comments and XML tags; everything else stays plain. */
export function CodeBlock({ code }) {
  const lines = code.replace(/\n$/, '').split('\n');
  return (
    <Box component="pre" sx={{ m: 0, p: { xs: 2, sm: 3 }, overflowX: 'auto', ...codeLineSx }}>
      <code>
        {lines.map((line, i) => (
          <Box component="span" key={i} sx={{ display: 'block' }}>
            {highlight(line)}
            {line === '' ? '​' : null}
          </Box>
        ))}
      </code>
    </Box>
  );
}

function highlight(line) {
  const trimmed = line.trimStart();
  if (trimmed.startsWith('#')) {
    return <Box component="span" sx={{ color: '#6b7286' }}>{line}</Box>;
  }
  if (trimmed.startsWith('<')) {
    return line.split(/(<\/?[\w.-]+>)/).map((part, i) =>
      part.startsWith('<') ? (
        <Box component="span" key={i} sx={{ color: candy.pink }}>{part}</Box>
      ) : (
        <Box component="span" key={i} sx={{ color: '#e8e9f0' }}>{part}</Box>
      ),
    );
  }
  const hash = line.indexOf('  #');
  const [cmd, comment] = hash >= 0 ? [line.slice(0, hash), line.slice(hash)] : [line, ''];
  const [head, ...rest] = cmd.split(' ');
  return (
    <>
      <Box component="span" sx={{ color: candy.teal }}>{head}</Box>
      {rest.length > 0 && <Box component="span" sx={{ color: '#e8e9f0' }}>{' ' + rest.join(' ')}</Box>}
      {comment && <Box component="span" sx={{ color: '#6b7286' }}>{comment}</Box>}
    </>
  );
}

export { codeLineSx };
