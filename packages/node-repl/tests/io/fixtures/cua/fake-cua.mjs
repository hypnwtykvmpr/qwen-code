/**
 * @license
 * Copyright 2026 Qwen Team
 * SPDX-License-Identifier: Apache-2.0
 */

/**
 * Synthetic Computer Use runtime with the facade shape of
 * `@qwen-code/cua-sdk/runtime`. Nothing here touches a desktop: every call is
 * recorded as `start`/`end`/`aborted` lines in the file named by
 * `CUA_FAKE_LOG`, so a test can prove what reached the driver and when.
 *
 * Per-call controls, read from the merged target and input objects:
 * - `holdMs`: stay in flight for that long (a delayed native action);
 * - `cooperative: true`: end early with `aborted` when the cell is cancelled;
 * - `hang: true`: never settle and ignore cancellation (a noncooperating call);
 * - `tag`: copied into the log line.
 */

import fs from 'node:fs';
import process from 'node:process';
import { clearTimeout, setTimeout } from 'node:timers';

const logPath = process.env['CUA_FAKE_LOG'];
let sequence = 0;

function record(entry) {
  if (logPath === undefined || logPath === '') return;
  fs.appendFileSync(
    logPath,
    JSON.stringify({ ...entry, pid: process.pid, at: Date.now() }) + '\n',
  );
}

function controls(...values) {
  const merged = {};
  for (const value of values)
    if (value !== null && typeof value === 'object')
      Object.assign(merged, value);
  return merged;
}

async function perform(name, input, signal) {
  const id = ++sequence;
  const tag = typeof input.tag === 'string' ? input.tag : null;
  record({ event: 'start', id, name, tag });
  if (input.hang === true) await new Promise(() => undefined);
  if (typeof input.holdMs === 'number') {
    try {
      await new Promise((resolve, reject) => {
        const timer = setTimeout(resolve, input.holdMs);
        if (input.cooperative === true && signal !== undefined) {
          const stop = () => {
            clearTimeout(timer);
            reject(new Error('The synthetic action was cancelled.'));
          };
          if (signal.aborted) stop();
          else signal.addEventListener('abort', stop, { once: true });
        }
      });
    } catch (error) {
      record({ event: 'aborted', id, name, tag });
      throw error;
    }
  }
  record({ event: 'end', id, name, tag });
  return `${name}:${id}`;
}

export function createCua(runtime) {
  const signal = () => runtime.signal;
  const action = (name) => (target, input) =>
    perform(name, controls(target, input), signal());
  const desktop = Object.freeze({
    getScreenshot: (input) =>
      perform('get_screenshot', controls(input), signal()),
    click: action('click'),
    doubleClick: action('double_click'),
    rightClick: action('right_click'),
    scroll: action('scroll'),
    drag: (input) => perform('drag', controls(input), signal()),
    typeText: (text, input) => perform('type_text', controls(input), signal()),
    pressKey: (key, input) => perform('press_key', controls(input), signal()),
    hotkey: (keys, input) => perform('hotkey', controls(input), signal()),
    keyDown: (key, input) => perform('key_down', controls(input), signal()),
    keyUp: (key, input) => perform('key_up', controls(input), signal()),
  });
  const app = (appName) =>
    Object.freeze({
      name: appName,
      getAXState: (input) =>
        perform('app.get_ax_state', controls(input), signal()),
      getScreenshot: (input) =>
        perform('app.get_screenshot', controls(input), signal()),
      click: (target, input) =>
        perform('app.click', controls(target, input), signal()),
      typeText: (text, input) =>
        perform('app.type_text', controls(input), signal()),
    });
  const browser = (browserName) =>
    Object.freeze({
      name: browserName,
      documentation: () => perform('browser.documentation', {}, signal()),
      tabs: Object.freeze({
        list: () => perform('browser.tabs.list', {}, signal()),
      }),
    });
  return Object.freeze({
    desktop,
    async getState(input) {
      return perform('get_state', controls(input), signal());
    },
    async getApp(selector) {
      await perform('get_app', {}, signal());
      return app(String(selector));
    },
    async getBrowser(name) {
      await perform('get_browser', {}, signal());
      return browser(String(name));
    },
    async getTab(reference) {
      await perform('get_tab', {}, signal());
      return browser(String(reference));
    },
    async createBrowserTab(name) {
      await perform('create_browser_tab', {}, signal());
      return browser(String(name));
    },
    rewriteDocumentation() {
      return 'synthetic Computer Use documentation';
    },
    async [Symbol.asyncDispose]() {},
  });
}
