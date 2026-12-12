import Box from '@mui/material/Box';
import CssBaseline from '@mui/material/CssBaseline';
import GlobalStyles from '@mui/material/GlobalStyles';
import { ThemeProvider } from '@mui/material/styles';
import Architecture from './sections/Architecture';
import Cta from './sections/Cta';
import Features from './sections/Features';
import Footer from './sections/Footer';
import Hero from './sections/Hero';
import NavBar from './sections/NavBar';
import Proof from './sections/Proof';
import Samples from './sections/Samples';
import { theme } from './theme';

const keyframes = {
  '@keyframes cbx-float': {
    '0%, 100%': { transform: 'translate3d(0, 0, 0) scale(1)' },
    '50%': { transform: 'translate3d(30px, 20px, 0) scale(1.08)' },
  },
  '@keyframes cbx-line': {
    from: { opacity: 0, transform: 'translateY(4px)' },
    to: { opacity: 1, transform: 'none' },
  },
  '@keyframes cbx-blink': { '50%': { opacity: 0 } },
  '@keyframes cbx-flow': { from: { backgroundPosition: '0 0' }, to: { backgroundPosition: '0 16px' } },
};

export default function App({ data }) {
  return (
    <ThemeProvider theme={theme}>
      <CssBaseline />
      <GlobalStyles styles={keyframes} />
      <NavBar data={data} />
      <Box component="main">
        <Hero data={data} />
        <Proof data={data} />
        <Features data={data} />
        <Architecture data={data} />
        <Samples data={data} />
        <Cta data={data} />
      </Box>
      <Footer data={data} />
    </ThemeProvider>
  );
}
