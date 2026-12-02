import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MonitorRepository, type OutboxItem } from '../src/monitoring.ts';
import { TelegramBot, TelegramNotifier, type TelegramTransport } from '../src/telegram.ts';

class FakeTelegram implements TelegramTransport {
  attempts:{chatId:string;text:string}[]=[];
  delivered:{chatId:string;text:string}[]=[];
  failChat?:string;
  async getUpdates(){return [];}
  async sendMessage(chatId:string,text:string){
    this.attempts.push({chatId,text});
    if(chatId===this.failChat)throw new Error('test delivery failure');
    this.delivered.push({chatId,text});
  }
}
function setup(){
  const dir=mkdtempSync(join(tmpdir(),'telegram-registration-'));
  const repo=new MonitorRepository(join(dir,'state.sqlite'));
  return {dir,repo,close(){repo.close();rmSync(dir,{recursive:true,force:true});}};
}
function queueItem(repo:MonitorRepository):OutboxItem {
  repo.recordProblem('/video/clip.mp4','test','test issue','Уведомление о проблеме',10);
  return repo.due(10)[0]!;
}

test('Telegram /start registers a private chat once; /stop removes it from recipients',async()=>{
  const f=setup(); const api=new FakeTelegram(); const bot=new TelegramBot(f.repo,api);
  try {
    await bot.handleUpdate({update_id:4,message:{chat:{id:101,type:'private'},text:'/start'}});
    await bot.handleUpdate({update_id:5,message:{chat:{id:101,type:'private'},text:'/start'}});
    assert.deepEqual(f.repo.subscribers(),['101']);
    assert.equal(api.delivered.filter(message=>message.text.includes('Вы зарегистрированы')).length,1);
    assert.equal(f.repo.telegramOffset(),6);
    await bot.handleUpdate({update_id:6,message:{chat:{id:101,type:'private'},text:'/stop'}});
    assert.deepEqual(f.repo.subscribers(),[]);
    assert.equal(f.repo.telegramOffset(),7);
  } finally {f.close();}
});

test('starting the bot in a group does not register the group as a notification recipient',async()=>{
  const f=setup(); const api=new FakeTelegram(); const bot=new TelegramBot(f.repo,api);
  try {
    await bot.handleUpdate({update_id:1,message:{chat:{id:-1001,type:'group'},text:'/start'}});
    assert.deepEqual(f.repo.subscribers(),[]);
    assert.match(api.delivered[0]?.text??'',/личный чат/);
  } finally {f.close();}
});

test('incident notifications fan out to registered chats and partial retries do not duplicate successful delivery',async()=>{
  const f=setup(); const api=new FakeTelegram(); const notifier=new TelegramNotifier(f.repo,api);
  try {
    f.repo.registerSubscriber('201',10); f.repo.registerSubscriber('202',10);
    const item=queueItem(f.repo);
    api.failChat='202';
    await assert.rejects(notifier.send(item),/Не доставлено в 1 личный чат/);
    assert.deepEqual(api.delivered.map(message=>message.chatId),['201']);
    api.failChat=undefined;
    await notifier.send(item);
    assert.deepEqual(api.delivered.map(message=>message.chatId),['201','202']);
    assert.equal(f.repo.pendingDeliveries(item.id).length,0);
  } finally {f.close();}
});

test('registration wakes queued notifications immediately',()=>{
  const f=setup();
  try {
    const item=queueItem(f.repo);
    f.repo.retry(item.id,item.attempts,10);
    assert.equal(f.repo.due(11).length,0);
    f.repo.registerSubscriber('301',20);
    assert.equal(f.repo.due(20).length,1);
  } finally {f.close();}
});
