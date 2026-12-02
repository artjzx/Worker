import { existsSync } from 'node:fs';
import { mkdir } from 'node:fs/promises';
import { dirname } from 'node:path';
import { hostname } from 'node:os';
import { loadEnvFile } from 'node:process';
import { fileURLToPath } from 'node:url';
import { loadConfig } from './config.ts';
import { LocalFileSystem } from './local-file-system.ts';
import { Monitor, MonitorRepository, type Notifier } from './monitoring.ts';
import type { FileSystem } from './file-system.ts';
import { runService } from './service.ts';
import { TelegramApiClient, TelegramBot, TelegramNotifier } from './telegram.ts';

const envPath=fileURLToPath(new URL('../.env',import.meta.url));
if(existsSync(envPath))loadEnvFile(envPath);
const command=process.argv[2];
if(command&&command!=='worker') {
  console.error('Использование: npm start worker');
  process.exit(2);
}
const config = loadConfig();
await mkdir(dirname(config.databasePath),{recursive:true});
if (!process.env.WATCH_ROOT) await mkdir(config.watchRoot,{recursive:true});
const repo = new MonitorRepository(config.databasePath);
const telegram=config.token?new TelegramApiClient(config.token):undefined;
const telegramNotifier=telegram?new TelegramNotifier(repo,telegram):undefined;
const monitorLabel=process.env.MONITOR_LABEL?.trim()||'Основной видеосервис';
const serverName=hostname();
const notifier: Notifier = telegramNotifier??{
  async send() { throw new Error('Не задан TELEGRAM_BOT_TOKEN; уведомление останется в очереди'); }
};
const notifySubscribers=async(text:string)=>{
  if(!telegramNotifier) { console.warn(`${new Date().toISOString()} WARN Telegram-уведомление о состоянии не отправлено: не задан TELEGRAM_BOT_TOKEN`); return; }
  try { await telegramNotifier.broadcast(text); }
  catch(error) { console.warn(`${new Date().toISOString()} WARN Не удалось разослать уведомление о состоянии воркера: ${error instanceof Error?error.message:'неизвестная ошибка'}`); }
};
const controller = new AbortController();
const stop = () => controller.abort();
process.once('SIGINT',stop); process.once('SIGTERM',stop);
console.log(`${new Date().toISOString()} ИНФО Воркер запущен; папка наблюдения: ${config.watchRoot}`);
const telegramTask=telegram?new TelegramBot(repo,telegram,(level,message)=>console.log(`${new Date().toISOString()} ${level.toUpperCase()} ${message}`)).run(controller.signal):undefined;
if(!telegram)console.warn(`${new Date().toISOString()} ПРЕДУПРЕЖДЕНИЕ Не задан TELEGRAM_BOT_TOKEN; зарегистрироваться в боте нельзя, уведомления сохраняются в очереди.`);
await notifySubscribers(`🟢 МОНИТОРИНГ ЗАПУЩЕН\n\nОбъект: ${monitorLabel}\nСервер: ${serverName}\n\nПроверяю новые видео, ход конвертации и готовность результатов.\nО сбоях и восстановлении сообщу сюда.`);
try {
  await runService({
    createFileSystem: () => new LocalFileSystem(config.watchRoot),
    cycle: async (fs: FileSystem) => { const monitor=new Monitor(fs,repo,notifier,config.monitor,()=>Date.now(),(level,message)=>console.log(`${new Date().toISOString()} ${level.toUpperCase()} ${message}`)); await monitor.scan(); if(config.converterDatabasePath) await monitor.scanConverterDatabase(config.converterDatabasePath,config.watchRoot); await monitor.flushOutbox(); },
    intervalMs: config.intervalMs, reconnectMaxMs: config.reconnectMaxMs, signal: controller.signal,
    onError: (error,ms) => console.error(`${new Date().toISOString()} ОШИБКА Проверка не удалась; повтор через ${ms} мс:`,error instanceof Error ? error.message : 'неизвестная ошибка'),
  });
} finally {
  console.log(`${new Date().toISOString()} ИНФО Воркер остановлен`);
  controller.abort();
  await telegramTask;
  await notifySubscribers(`🔴 МОНИТОРИНГ ОСТАНОВЛЕН\n\nОбъект: ${monitorLabel}\nСервер: ${serverName}\n\nПроверка видео и уведомления приостановлены. Запустите мониторинг снова, чтобы возобновить контроль.`);
  repo.close();
  process.off('SIGINT',stop); process.off('SIGTERM',stop);
}
