import {test,expect} from '@playwright/test';
import {resolve} from 'node:path';
import {fileURLToPath} from 'node:url';
const runtime=fileURLToPath(new URL('../../infrastructure/runtime/web/',import.meta.url));

test.beforeEach(async({page})=>{
  await page.route('**/*',route=>{
    const host=new URL(route.request().url()).hostname;
    return ['127.0.0.1','localhost'].includes(host)?route.continue():route.abort();
  });
  await page.goto('/');
  await expect(page.getByRole('heading',{name:'Overview',exact:true})).toBeVisible();
  await expect(page.getByText('Chargement des agrégats réels…')).toHaveCount(0);
});

test('eight real pages, charts, navigation, refresh and privacy',async({page})=>{
  const errors:string[]=[];page.on('pageerror',e=>errors.push(e.message));
  const names=['Overview','Trending Hashtags','Sentiment Analysis','Topic Discovery','Timeline Analytics','Alerts','Reports','Data Quality'];
  for(const name of names){
    await page.getByRole('link',{name,exact:true}).click();
    await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
    await expect(page.getByText('Chargement des agrégats réels…')).toHaveCount(0);
    await expect(page.getByRole('alert')).toHaveCount(0);
  }
  await page.getByRole('button',{name:'↻ Actualiser',exact:true}).click();
  await expect(page.getByText('Chargement des agrégats réels…')).toHaveCount(0);
  await page.getByRole('link',{name:'Sentiment Analysis',exact:true}).click();
  await expect(page.locator('.reading-row')).toHaveCount(4);
  await expect(page.locator('.reading')).toContainText('410');await expect(page.locator('.reading')).toContainText('266');await expect(page.locator('.reading')).toContainText('236');
  await expect(page.locator('.chart svg')).toHaveCount(1);
  const box=await page.locator('.chart').boundingBox();
  expect(box).not.toBeNull();
  await page.locator('.chart').hover({position:{x:box!.width/2+80,y:box!.height*.43}});
  await expect(page.locator('.chart svg').getByText(/^(410|266|236)$/)).toBeVisible();
  await page.getByRole('link',{name:'Topic Discovery',exact:true}).click();
  await expect(page.locator('.topic')).toHaveCount(5);
  await expect(page.locator('.topic').first()).toContainText('319');
  await page.goBack();await expect(page.getByRole('heading',{name:'Sentiment Analysis',exact:true})).toBeVisible();
  expect(errors).toEqual([]);
});

test('topic pagination uses the API and retains real results',async({page})=>{
  await page.getByRole('link',{name:'Topic Discovery',exact:true}).click();
  await expect(page.locator('.topic')).toHaveCount(5);
  await page.getByLabel('Résultats par page').selectOption('1');
  await expect(page.locator('.topic')).toHaveCount(1);await expect(page.locator('.topic h2')).toHaveText('Sujet 1');
  await page.getByRole('button',{name:'Suivant →',exact:true}).click();
  await expect(page.locator('.topic h2')).toHaveText('Sujet 2');
  await page.getByRole('button',{name:'← Précédent',exact:true}).click();
  await expect(page.locator('.topic h2')).toHaveText('Sujet 1');
});

test('UTC filters, empty state and reset',async({page})=>{
  await page.getByRole('link',{name:'Timeline Analytics',exact:true}).click();
  await expect(page.locator('.chart svg')).toHaveCount(1);
  await page.getByLabel('Depuis',{exact:true}).fill('2030-01-01');
  await expect(page.getByRole('heading',{name:'Aucune période dans cet intervalle'})).toBeVisible();
  await page.getByRole('button',{name:'Réinitialiser',exact:true}).click();
  await expect(page.locator('.chart svg')).toHaveCount(1);
  await expect(page.getByLabel('Depuis',{exact:true})).toHaveValue('');
});

test('CSV actions download real aggregate reports',async({page})=>{
  const download=page.waitForEvent('download');await page.getByRole('button',{name:'↓ Exporter CSV',exact:true}).click();
  const file=await download;expect(file.suggestedFilename()).toContain('overview');
  await file.saveAs(resolve(runtime,'download-overview.csv'));
  await page.getByRole('link',{name:'Reports',exact:true}).click();
  for(const name of ['Hashtags','Sentiments','Sujets','Série horaire','Langues','Qualité du pipeline']){
    const waiting=page.waitForEvent('download');await page.getByRole('button',{name:new RegExp(name+' Télécharger')}).click();
    const report=await waiting;expect(report.suggestedFilename()).toMatch(/\.csv$/);
    await report.saveAs(resolve(runtime,report.suggestedFilename()));
  }
});

test('honest alerts and responsive menu',async({page})=>{
  await page.getByRole('link',{name:'Alerts',exact:true}).click();
  await expect(page.getByRole('heading',{name:'Historique insuffisant pour confirmer un pic'})).toBeVisible();
  await page.setViewportSize({width:390,height:844});
  await page.getByRole('button',{name:'Ouvrir le menu'}).click();
  await page.getByRole('link',{name:'Overview',exact:true}).click();
  await expect(page.getByRole('heading',{name:'Overview',exact:true})).toBeVisible();
  expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBeTruthy();
});

test('API outage displays an error and retry restores real data',async({page})=>{
  await page.route('http://127.0.0.1:18000/api/**',route=>route.abort());
  await page.getByRole('button',{name:'↻ Actualiser',exact:true}).click();
  await expect(page.getByRole('alert')).toBeVisible();
  await page.unroute('http://127.0.0.1:18000/api/**');
  await page.getByRole('button',{name:'Réessayer',exact:true}).click();
  await expect(page.getByRole('alert')).toHaveCount(0);
  await expect(page.locator('.kpis')).toContainText('958');
});
