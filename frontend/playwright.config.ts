import {defineConfig} from '@playwright/test';
import {fileURLToPath} from 'node:url';
const runtime=fileURLToPath(new URL('../infrastructure/runtime/web/',import.meta.url));
export default defineConfig({
  testDir:'./tests',workers:1,fullyParallel:false,retries:0,timeout:45000,
  reporter:[['list'],['json',{outputFile:runtime+'playwright-results.json'}]],
  outputDir:runtime+'playwright-artifacts',
  use:{baseURL:'http://127.0.0.1:15173',headless:true,viewport:{width:1440,height:1000},
    screenshot:'off',video:'off',trace:'off',
    launchOptions:{executablePath:'C:/Program Files/Google/Chrome/Application/chrome.exe',chromiumSandbox:true,
      args:['--disable-background-networking','--disable-component-update','--disable-sync','--no-first-run','--no-default-browser-check']}}
});
