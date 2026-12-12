import { StrictMode } from 'react';
import { createRoot } from 'react-dom/client';
import App from './App';

// layouts/home.html renders the front matter of content/_index.md into #home-data.
const data = JSON.parse(document.getElementById('home-data').textContent);

createRoot(document.getElementById('root')).render(
  <StrictMode>
    <App data={data} />
  </StrictMode>,
);
