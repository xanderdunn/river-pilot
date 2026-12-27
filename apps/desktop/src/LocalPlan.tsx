import { invoke } from '@tauri-apps/api/core';
import { useCallback, useEffect, useRef, useState } from 'react';
import { planName } from './ChatgptControls';
import { LastChecked, ProviderLimitPools, ProviderLimitsInline } from './UsageLimits';
import type { ProviderConfig, ProviderLimits, ProviderLimitWindow } from './types';

interface Reading {
  signedOut?: boolean;
  plan?: string;
  modelNames?: Record<string, string>;
  windows: ProviderLimitWindow[];
  checkedAt: string;
}

/** Mounted on the saved profile, including while the row is collapsed. */
export function useLocalPlan(
  provider: ProviderConfig,
  refresh: number,
  refetch: () => Promise<void>,
) {
  const [reading, setReading] = useState<Reading>();
  const [pending, setPending] = useState<'login' | 'check' | null>('check');
  const [failed, setFailed] = useState(false);
  const google = provider.api === 'antigravity';
  const profile = provider.baseUrl;
  const request = useRef(0);
  const signingIn = useRef(false);
  const run = useCallback(
    async (login: boolean) => {
      if (signingIn.current && !login) return;
      const id = ++request.current;
      signingIn.current = login;
      setPending(login ? 'login' : 'check');
      setFailed(false);
      try {
        if (login) {
          setReading(undefined);
          await invoke('local_plan', { google, profile, login: true });
          if (id !== request.current) return;
          void refetch();
        }
        const result = await invoke<Reading>('local_plan', { google, profile, login: false });
        if (id === request.current) setReading({ ...result, checkedAt: new Date().toISOString() });
      } catch (error) {
        console.debug('Checking local provider', error);
        if (id === request.current) {
          setFailed(true);
          setReading(undefined);
        }
      } finally {
        if (id === request.current) {
          signingIn.current = false;
          setPending(null);
        }
      }
    },
    [google, profile, refetch],
  );
  useEffect(() => {
    // A superseded mount or refresh should not launch another CLI process.
    let active = true;
    queueMicrotask(() => {
      if (active) void run(false);
    });
    return () => {
      active = false;
    };
  }, [run, refresh]);
  useEffect(
    () => () => {
      request.current++;
    },
    [],
  );
  const name = provider.name || provider.id;
  const limits: ProviderLimits | undefined = reading?.windows.length
    ? {
        name,
        account: provider.id,
        signIn: 0,
        checkedAt: reading.checkedAt,
        windows: reading.windows,
      }
    : undefined;
  const label =
    pending === 'login'
      ? 'Signing in…'
      : failed
        ? 'Account unavailable'
        : reading?.signedOut
          ? 'Signed out'
          : !reading
            ? 'Checking account…'
            : planName(reading.plan) || (limits ? 'Connected' : 'Limits unavailable');
  const message =
    pending === 'login'
      ? 'Waiting for browser approval…'
      : pending
        ? 'Checking limits…'
        : failed
          ? 'Check the CLI installation, profile folder and sign-in.'
          : reading?.signedOut
            ? 'Sign in to see your plan limits.'
            : !limits
              ? 'The CLI did not report plan limits.'
              : profile === 'default'
                ? 'Default profile'
                : profile;
  const summary = limits && (
    <ProviderLimitsInline limits={{ ...limits, windows: limits.windows.slice(0, 2) }} />
  );
  const details = (
    <>
      <section aria-label={name + ' account'}>
        <span role="status">{message}</span>
        <button type="button" disabled={pending === 'check'} onClick={() => void run(true)}>
          {pending === 'login' ? 'Retry sign-in' : limits ? 'Switch account' : 'Sign in'}
        </button>
        <button type="button" disabled={!!pending} onClick={() => void run(false)}>
          Check limits
        </button>
      </section>
      {google && profile !== 'default' && (
        <small>Antigravity saves login tokens in this folder. Keep it private.</small>
      )}
      {limits && <ProviderLimitPools limits={limits} />}
      {limits && <LastChecked limits={limits} />}
    </>
  );
  return {
    label,
    modelNames: reading?.modelNames,
    summary,
    details,
    tone:
      failed || reading?.signedOut
        ? ('warn' as const)
        : !reading
          ? ('quiet' as const)
          : ('ok' as const),
  };
}
