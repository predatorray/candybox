import { alpha, createTheme } from '@mui/material/styles';

// Brand palette. The candy colours are the ones in static/logo.svg; violet and pink also match
// the web dashboard's dark theme (candybox-web/src/theme/theme.ts), so the site and the product
// read as one brand.
export const candy = {
  pink: '#FF5C8A',
  yellow: '#FFC247',
  teal: '#4ECDC4',
  violet: '#7C6CFF',
  blue: '#3A6FF8',
};

export const candyCycle = [candy.violet, candy.pink, candy.teal, candy.yellow, candy.blue];

export const brandGradient = `linear-gradient(100deg, ${candy.violet} 0%, ${candy.pink} 55%, ${candy.yellow} 100%)`;

export const fontSans =
  '"Inter Variable", Inter, ui-sans-serif, system-ui, -apple-system, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif';
export const fontMono =
  '"JetBrains Mono Variable", "JetBrains Mono", ui-monospace, SFMono-Regular, Menlo, Consolas, monospace';

const background = '#07080c';
const paper = '#0e1016';

export const theme = createTheme({
  palette: {
    mode: 'dark',
    primary: { main: '#a48cff', contrastText: '#0b0c10' },
    secondary: { main: '#ff6b9a' },
    background: { default: background, paper },
    text: { primary: '#eef0f6', secondary: '#9aa1b2' },
    divider: 'rgba(255,255,255,0.08)',
  },
  shape: { borderRadius: 12 },
  typography: {
    fontFamily: fontSans,
    // Headings on the home page are shown in title case (each word capitalised). This theme is
    // only used by the home page, so the manual's headings are unaffected.
    h1: { fontWeight: 800, letterSpacing: '-0.04em', lineHeight: 1.04, textTransform: 'capitalize' },
    h2: { fontWeight: 750, letterSpacing: '-0.03em', lineHeight: 1.12, textTransform: 'capitalize' },
    h3: { fontWeight: 700, letterSpacing: '-0.02em', textTransform: 'capitalize' },
    h4: { textTransform: 'capitalize' },
    h5: { fontWeight: 650, letterSpacing: '-0.01em', textTransform: 'capitalize' },
    h6: { fontWeight: 650, letterSpacing: '-0.01em', textTransform: 'capitalize' },
    overline: { fontWeight: 700, letterSpacing: '0.14em', lineHeight: 1.6 },
    button: { textTransform: 'none', fontWeight: 600, letterSpacing: 0 },
  },
  components: {
    MuiCssBaseline: {
      styleOverrides: {
        html: { scrollBehavior: 'smooth' },
        body: { backgroundColor: background, WebkitFontSmoothing: 'antialiased' },
        '::selection': { background: alpha(candy.violet, 0.45), color: '#fff' },
        code: { fontFamily: fontMono },
        '@media (prefers-reduced-motion: reduce)': {
          '*, *::before, *::after': { animation: 'none !important', transition: 'none !important' },
          html: { scrollBehavior: 'auto' },
        },
      },
    },
    MuiButton: {
      defaultProps: { disableElevation: true },
      styleOverrides: {
        root: { borderRadius: 10, paddingInline: 18 },
        sizeLarge: { padding: '11px 22px', fontSize: '1rem' },
        containedPrimary: {
          color: '#fff',
          backgroundImage: `linear-gradient(135deg, ${candy.violet} 0%, ${candy.pink} 100%)`,
          boxShadow: `0 8px 30px -8px ${alpha(candy.violet, 0.7)}`,
          transition: 'transform .2s ease, box-shadow .2s ease, filter .2s ease',
          '&:hover': {
            filter: 'brightness(1.08)',
            transform: 'translateY(-1px)',
            boxShadow: `0 12px 36px -8px ${alpha(candy.pink, 0.7)}`,
          },
        },
        outlined: {
          borderColor: 'rgba(255,255,255,0.18)',
          color: '#eef0f6',
          backgroundColor: 'rgba(255,255,255,0.02)',
          backdropFilter: 'blur(6px)',
          '&:hover': { borderColor: 'rgba(255,255,255,0.4)', backgroundColor: 'rgba(255,255,255,0.06)' },
        },
      },
    },
    MuiLink: { defaultProps: { underline: 'none' } },
    MuiTab: {
      styleOverrides: {
        root: { textTransform: 'none', fontWeight: 600, minHeight: 44, fontSize: '0.875rem' },
      },
    },
    MuiTooltip: { defaultProps: { arrow: true } },
  },
});
