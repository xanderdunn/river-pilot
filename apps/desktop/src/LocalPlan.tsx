import { invoke } from '@tauri-apps/api/core';
import { useState } from 'react';
import type { ProviderConfig } from './types';

type Limit = { label: string; remaining: number; reset: string | null };

export function LocalPlan({ provider }: { provider: ProviderConfig }) {
  const [pending, setPending] = useState(false);
  const [message, setMessage] = useState('');
  const [limits, setLimits] = useState<Limit[]>([]);
  const google = provider.api === 'antigravity';
  const profile = provider.baseUrl;
  const run = async (login: boolean) => {
    setPending(true);
    setLimits([]);
    setMessage(login ? 'Complete sign-in in your browser…' : 'Checking limits…');
    try {
      if (login) await invoke('local_plan', { google, profile, login: true });
      const rows = await invoke<Limit[]>('local_plan', { google, profile, login: false });
      setLimits(rows);
      setMessage(
        rows.length
          ? 'Checked ' + new Date().toLocaleTimeString()
          : 'No plan limits reported. Check your sign-in.',
      );
    } catch (error) {
      setMessage(String(error));
    } finally {
      setPending(false);
    }
  };
  const command = google ? 'agy login' : 'claude auth login';
  return (
    <section
      style={{
        padding: '12px 0',
        display: 'grid',
        gap: 8,
        borderBottom: '1px solid color-mix(in srgb,currentColor 15%,transparent)',
      }}
    >
      <div style={{ display: 'flex', flexWrap: 'wrap', alignItems: 'center', gap: 8 }}>
        <strong style={{ marginRight: 'auto' }}>
          {provider.name || provider.id} · Plan limits
        </strong>
        <button type="button" className="action" disabled={pending} onClick={() => void run(true)}>
          Sign in
        </button>
        <button type="button" className="action" disabled={pending} onClick={() => void run(false)}>
          Check limits
        </button>
      </div>
      <small style={{ overflowWrap: 'anywhere' }}>
        Local profile · {profile} {profile === 'default' && '· ' + command}
        {google && profile !== 'default' && (
          <span> · Antigravity saves login tokens in this folder. Keep it private.</span>
        )}
      </small>
      {limits.map((row, i) => (
        <div key={i} style={{ display: 'grid', gap: 4 }}>
          <span>
            {row.label} · <b>{row.remaining}% left</b>
          </span>
          <progress
            aria-label={row.label}
            style={{ width: '100%' }}
            max={100}
            value={row.remaining}
          />
          {row.reset && Number.isFinite(Date.parse(row.reset)) && (
            <small>Resets {new Date(row.reset).toLocaleString()}</small>
          )}
        </div>
      ))}
      <small role="status">{message}</small>
    </section>
  );
}
