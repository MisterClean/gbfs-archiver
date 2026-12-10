import { bindings, defineConfig } from 'cf/config';

export default defineConfig({
  worker: {
    name: 'gbfs-archive',
    entrypoint: './worker.mjs',
    compatibilityDate: '2026-12-10',
    workersDev: true,
    previewUrls: false,
    env: {
      ARCHIVE: bindings.r2({ name: 'gbfs-archive-public' }),
      PUBLIC_SYSTEMS: bindings.text('example'),
      SYNTHETIC_SYSTEMS: bindings.text('example'),
    },
  },
});
