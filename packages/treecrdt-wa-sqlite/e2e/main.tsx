import React from 'react';
import { createRoot } from 'react-dom/client';
import { createTreecrdtClient } from '@treecrdt/wa-sqlite';
import App from './src/App.js';
import './src/bench';
import './src/conformance';
import './src/closed-client';
import './src/drop-opfs';
import './src/lifecycle';
import './src/responsiveness';
import './src/sync';

declare global {
  interface Window {
    createTreecrdtClient: typeof createTreecrdtClient;
  }
}

window.createTreecrdtClient = createTreecrdtClient;

const container = document.getElementById('root');
if (!container) {
  throw new Error('Missing root element');
}

createRoot(container).render(
  <React.StrictMode>
    <App />
  </React.StrictMode>,
);
