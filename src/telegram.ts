import { setTimeout as delay } from 'node:timers/promises';
import type { MonitorRepository, MonitorLog, Notifier, OutboxItem } from './monitoring.ts';

export interface TelegramUpdate {
  update_id: number;
  message?: { text?: string; chat: { id: number | string; type: string } };
}

export interface TelegramTransport {
  getUpdates(offset: number, signal: AbortSignal): Promise<TelegramUpdate[]>;
  sendMessage(chatId: string, text: string): Promise<void>;
}

interface TelegramResponse<T> { ok?: boolean; result?: T; description?: string }

/** Minimal Telegram Bot API client. It never logs the token or request URL. */
export class TelegramApiClient implements TelegramTransport {
  private readonly token:string;
  private readonly request:typeof fetch;
  constructor(token: string, request = fetch) {
    this.token=token; this.request=request;
    if (!token.trim()) throw new Error('Не задан токен Telegram-бота');
  }
  private async call<T>(method: string, payload: object, timeoutMs: number, signal?: AbortSignal): Promise<T> {
    const requestSignal=signal?AbortSignal.any([signal,AbortSignal.timeout(timeoutMs)]):AbortSignal.timeout(timeoutMs);
    const response=await this.request(`https://api.telegram.org/bot${this.token}/${method}`,{
      method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(payload),signal:requestSignal,
    });
    const body=await response.json() as TelegramResponse<T>;
    if(!response.ok||!body.ok)throw new Error(`Ошибка Telegram API: ${body.description??'HTTP '+response.status}`);
    return body.result as T;
  }
  async getUpdates(offset:number,signal:AbortSignal):Promise<TelegramUpdate[]> {
    return this.call<TelegramUpdate[]>('getUpdates',{offset,timeout:20,allowed_updates:['message']},25000,signal);
  }
  async sendMessage(chatId:string,text:string):Promise<void> {
    await this.call('sendMessage',{chat_id:chatId,text},10000);
  }
}

/** Registers users who explicitly start the bot and polls incoming commands. */
export class TelegramBot {
  private readonly repository:MonitorRepository;
  private readonly api:TelegramTransport;
  private readonly log:MonitorLog;
  constructor(repository:MonitorRepository,api:TelegramTransport,log:MonitorLog=()=>{}) {
    this.repository=repository;this.api=api;this.log=log;
  }

  async handleUpdate(update:TelegramUpdate):Promise<void> {
    const message=update.message;
    if(!message?.text){this.repository.saveTelegramOffset(update.update_id+1);return;}
    const chatId=String(message.chat.id);
    const command=(message.text.trim().split(/\s+/,1)[0]??'').split('@',1)[0].toLowerCase();
    let reply:string|undefined;
    if(message.chat.type!=='private') {
      reply='Для регистрации откройте личный чат с ботом и отправьте /start. Уведомления приходят только в личные чаты.';
    } else if(command==='/start') {
      const added=this.repository.registerSubscriber(chatId);
      reply=added?'✅ Вы зарегистрированы для получения уведомлений о видео.\n\nКоманды:\n/help — помощь\n/stop — отключить уведомления'
        :'Вы уже зарегистрированы и получаете уведомления.\n/stop — отключить их.';
      this.log('info',added?`Новый подписчик Telegram зарегистрирован (чат ${chatId})`:`Подписчик Telegram повторно запустил бота (чат ${chatId})`);
    } else if(command==='/stop') {
      const removed=this.repository.unregisterSubscriber(chatId);
      reply=removed?'Подписка отключена. Чтобы снова получать уведомления, отправьте /start.':'Подписка уже отключена. Для регистрации отправьте /start.';
    } else if(command==='/help') {
      reply='Этот бот присылает уведомления о проблемах с видео.\n/start — регистрация и включение уведомлений\n/stop — отключение уведомлений';
    }
    if(reply)await this.api.sendMessage(chatId,reply);
    this.repository.saveTelegramOffset(update.update_id+1);
  }

  async run(signal:AbortSignal):Promise<void> {
    let failures=0;
    while(!signal.aborted) {
      try {
        const updates=await this.api.getUpdates(this.repository.telegramOffset(),signal);
        for(const update of updates)await this.handleUpdate(update);
        failures=0;
      } catch(error) {
        if(signal.aborted)break;
        failures++;
        const retryMs=Math.min(60000,1000*2**Math.min(failures-1,6));
        this.log('warn',`Связь с Telegram прервана; повтор через ${Math.round(retryMs/1000)} сек.: ${error instanceof Error?error.message:'неизвестная ошибка'}`);
        await delay(retryMs,undefined,{signal}).catch(()=>{});
      }
    }
  }
}

/** Durable, per-recipient fanout; a partial failure never resends to successful chats. */
export class TelegramNotifier implements Notifier {
  private readonly repository:MonitorRepository;
  private readonly api:TelegramTransport;
  constructor(repository:MonitorRepository,api:TelegramTransport) { this.repository=repository;this.api=api; }
  /** Best-effort lifecycle broadcast to users who have explicitly subscribed with /start. */
  async broadcast(text:string):Promise<void> {
    const subscribers=this.repository.subscribers();
    if(!subscribers.length)throw new Error('Нет подписчиков Telegram; сначала отправьте боту /start');
    const failures:string[]=[];
    for(const chatId of subscribers) {
      try { await this.api.sendMessage(chatId,text); }
      catch(error) { failures.push(error instanceof Error?error.message:'неизвестная ошибка'); }
    }
    if(failures.length)throw new Error(`Не доставлено в ${failures.length} личный чат: ${failures[0]}`);
  }
  async send(item:OutboxItem):Promise<void> {
    const subscribers=this.repository.subscribers();
    if(!subscribers.length)throw new Error('Пока никто не зарегистрировался в боте; уведомление останется в очереди');
    this.repository.addDeliveries(item.id,subscribers);
    const pending=this.repository.pendingDeliveries(item.id);
    const failures:string[]=[];
    for(const chatId of pending) {
      try { await this.api.sendMessage(chatId,item.text); this.repository.markDeliverySent(item.id,chatId); }
      catch(error) { failures.push(error instanceof Error?error.message:'неизвестная ошибка'); }
    }
    if(failures.length)throw new Error(`Не доставлено в ${failures.length} личный чат: ${failures[0]}`);
  }
}
