import Box from '@mui/material/Box';

// The mark from static/logo.svg, inline so it inherits sizing and needs no extra request.
export default function Logo({ size = 32, sx }) {
  return (
    <Box
      component="svg"
      viewBox="40 70 160 130"
      width={size}
      height={size}
      aria-hidden="true"
      sx={{ display: 'block', flexShrink: 0, ...sx }}
    >
      <circle cx="96" cy="118" r="22" fill="#FF5C8A" />
      <circle cx="146" cy="104" r="17" fill="#FFC247" />
      <circle cx="138" cy="146" r="15" fill="#4ECDC4" />
      <circle cx="104" cy="156" r="12" fill="#7C6CFF" />
      <path
        d="M60 145 L60 180 L180 180 L180 90"
        fill="none"
        stroke="#3A6FF8"
        strokeWidth="14"
        strokeLinecap="round"
        strokeLinejoin="round"
      />
    </Box>
  );
}
