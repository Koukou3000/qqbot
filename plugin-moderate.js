// plugin-moderate.js
const COS = require("cos-nodejs-sdk-v5");
const fs = require('fs/promises');
const { spawn } = require("child_process");
const { randomUUID } = require("crypto");



if (process.env.NODE_ENV !== 'production') {
  require('dotenv').config({ path: '.env.local' })
}
const SecretId = process.env.COS_SECRET_ID
const SecretKey = process.env.COS_SECRET_KEY

const cos = new COS({
  SecretId,
  SecretKey
})


const WAIT_MS = 4000 // 防抖倒计时，收到新消息就刷新
const MAX_PENDING_IMAGES = 50 // 批处理一次最多50张图 
const MAX_BATCH_WAIT = 10000 // 批处理超时时间
const MAX_FFMEPG_WAIT = 5000; // 单个缩略图生成任务最大耗时
const VIDEO_RETRY_INTERVAL = 500; // 批处理未超时，缩略图生成任务一次延长的时间 
const SCORE_THRESHOLD = 56;
const BLANK_LINE_BASE = 28;
const MAX_FFMPEG_CONCURRENT = 3; // 限制同时最多ffmpeg进程数
let runningFFmpegCount = 0; 

// 隔离不同群聊频道的状态
const auditSwitchMap = new Map() // 图片审核开关，默认关闭
const channelStates = new Map()


module.exports = (ctx) => {
  ctx.on('message', async (session) => {

    const channelId = session.event.channel.id
    const state = getChannelState(channelId)

    // 只处理群消息
    const isGroup = session.event.subtype === 'group';
    if (!isGroup) return;

    // @机器人 on/off 控制开关 ==========
    const isAtSelf = session._stripped.atSelf; // 判断是否at了机器人
    const msgRaw = session.content.trim().toLowerCase(); 
    if (isAtSelf) {
      if (msgRaw.includes('on')) {
        auditSwitchMap.set(channelId, true)
        return await session.send('✅ 图片审核已开启（8~19检测，周日除外）');
      }
      if (msgRaw.includes('off')) {
        auditSwitchMap.delete(channelId)
        return await session.send('❌ 图片审核已关闭');
      }
    }
    // 关闭时，直接退出，不处理任何图片
    if (!auditSwitchMap.get(channelId)) {
      return; 
    }

    // 时段限制 
    if (!isWorkTime()) return;
  
    // ========== 第四步：提取当前消息所有图片链接 ==========    
    console.log('============== ', new Date().toLocaleTimeString(), ' ==================') 

    const currentInputs = []
    const videoTasks = []

    for (const el of session.elements) {    

      if (el.type === 'img') {
        currentInputs.push({
          Url: el.attrs.src,
          LargeImageDetect: 1
        });
      }
      else if (el.type === 'video') {  
        // FFmpeg 并发限流
        if (runningFFmpegCount >= MAX_FFMPEG_CONCURRENT) {
          console.warn('FFmpeg截图并发数达到上限，跳过本条视频', el.attrs.src)
          continue;
        }
        runningFFmpegCount++
        const taskPromise = processSingleVideo(el.attrs.src, state)
          .finally(() => {
            runningFFmpegCount--
          })
        videoTasks.push(taskPromise)
      }
    }

    // 重新计时，延时WAIT_MS后处理pendingInputs
    clearBatchTimer(state)
    state.batchStart = Date.now()
    if (currentInputs.length > 0) {
      pushPending(state, ...currentInputs)
    }
    state.imageBatchTimer = setTimeout(() => {
      consumePendingInputs(channelId, state, session)
    }, WAIT_MS);
    

    (async () => {
      // 并行等待所有视频，单个超时/报错不影响其他视频
      const videoResults = await Promise.allSettled(videoTasks)
      
      // 图片还未过期，装入pendingInputs等待消费
      if (channelStates.has(channelId)) {
        for (const item of videoResults) {
          if (item.status === 'fulfilled' && item.value) {
            pushPending(state, item.value)
          } 
        }
      }
        
    })();
 
  });
}; 


/**
 * 获取/初始化频道状态
 */
function getChannelState(channel_id) {
  if (!channelStates.has(channel_id)) {
    channelStates.set(channel_id, {
      imageBatchTimer: null,  
      pendingInputs: [],  //` 一批准备请求审核的图片
      batchStart: Date.now(), // 记录批次开始时间，用于超时熔断
      processingVideos: 0,  // 生成缩略图任务进行中的数量
    })
  }  
  return channelStates.get(channel_id)
}


/**
 * 图片进入队列待消费
 */
function pushPending(state, ...obj) {
  state.pendingInputs.push(...obj)
  if (state.pendingInputs.length > MAX_PENDING_IMAGES) {
    state.pendingInputs = state.pendingInputs.slice(-MAX_PENDING_IMAGES)
  }
}


/**
 * 全局统一批量审核执行函数（脱离message闭包）
 * @param channelId 频道ID（用于报错日志）
 * @param state 频道状态
 * @param session 当前消息会话（独立传入，不共享覆盖）
 */
async function consumePendingInputs(channelId, state, session) {
  // 当前会话还有处理中的视频
  if (state.processingVideos > 0) {
    // 批处理未超时 → 延后重试
    if (Date.now() - state.batchStart <= MAX_BATCH_WAIT) {
      console.log(`频道${channelId}：仍在生成视频缩略图，延后${VIDEO_RETRY_INTERVAL}ms重试`)
      clearBatchTimer(state)
      state.imageBatchTimer = setTimeout(() => {
        consumePendingInputs(channelId, state, session)
      }, VIDEO_RETRY_INTERVAL);
      return;  // 代码不继续向下执行
    }
    else {
      console.warn(`频道${channelId}：等待视频缩略图生成超时，提交现有已就绪媒体，未转换完成的视频丢弃`);
    }
  }

  // 批处理超时/所有视频处理完毕 → 消费 pendingInputs
  const batch = [...state.pendingInputs]
  state.pendingInputs = []
  clearBatchTimer(state)


  if (batch.length === 0) return;

  try {
    const jobsRaw = await getImageBatchAuditing(batch)
    const jobs = Array.isArray(jobsRaw) ? jobsRaw : jobsRaw ? [jobsRaw] : []
      
    let qualifiedTimes = 0 // 审核正常的图片数
    let lines = []

    for (let job of jobs) {
      const { Result, PornInfo } = job
      const { Score, Label } = PornInfo
      if (Result === '1') {
        lines.push(`🦍 ${Label}`)
      }
      else if (Result === '2' || Score >= SCORE_THRESHOLD) {
        lines.push(`🥵 ${Score}`)
      }
      else {
        lines.push(`😎 ${Score}`)
        qualifiedTimes++
      }
    }

    // 全部合规不发送消息
    if (qualifiedTimes === jobs.length) return;
    
    let message = getBlankLines(qualifiedTimes) + lines.join('\r\n')
    await session.send(message)
  } 
  catch (err) {
    console.error(`频道${channelId}：批量审核/发送失败`, err);
  }
  finally {
    channelStates.delete(channelId)
  }
}


/**
 * 清空频道定时器
 */
function clearBatchTimer(state) {
  if (state.imageBatchTimer) {
    clearTimeout(state.imageBatchTimer)
    state.imageBatchTimer = null
  }
}


/** 
 * 抽离单个视频处理函数
 */
async function processSingleVideo(src, state) {
  let tempImgPath = null;
  try {
    state.processingVideos++
    tempImgPath = await extractThumb(src)
    const imgbase64 = await fileToBase64(tempImgPath)
    return {
      Content: imgbase64,
      LargeImageDetect: 1
    }
  } catch (err) {
    console.warn('视频缩略图生成失败，跳过', src)
  } finally {
    state.processingVideos--
    if (tempImgPath) {
      await fs.unlink(tempImgPath).catch((e) => {
        console.warn('临时缩略图删除失败', tempImgPath, e.message);
      })
    }
  }
}


/**
 * FFmpeg截取视频首帧缩略图
 */
function extractThumb(videoPath) {
  const tempFile = `thumb_${randomUUID()}.jpg` 
  return new Promise((resolve, reject) => {
    let isResolved = false // 1.防止[p.error, p.close]同时触发；2.防止[超时, p.close]同时触发

    // 全局超时兜底，卡死强制杀进程
    const ffmpegWorkTimer = setTimeout(() => {
      if (isResolved) return;
      isResolved = true
      try { p.kill('SIGKILL') } catch {}
      reject(new Error('ffmpeg 处理超时'))
    }, MAX_FFMEPG_WAIT)
    
    const args = [
      '-y', // 避免产生交互式等待
      '-timeout', '3000000', // 连接超时3秒直接断开
      '-analyzeduration', '1M',  // 缓冲耗时达到 1 秒 → 停止预读
      '-probesize', '1M', // 读取数据达到 1MB → 停止预读
      
      '-ss','0',  // 从0秒开始
      '-i', videoPath,
      '-frames:v','1',
      '-q:v', '3', // -quality:video 1~31 
      tempFile 
    ]
    const p = spawn('ffmpeg', args) 
   

    const MAX_ERROR_LENGTH = 2048; // 保留 2KB 用于定位问题
    let errorString = '' // FFmpeg 进程成功启动，但内部执行出错打印
    p.stderr.on('data', d => {
      errorString += d.toString()
      if (errorString.length > MAX_ERROR_LENGTH) {
        errorString = errorString.slice(-MAX_ERROR_LENGTH)
      }
    })

    p.on('error', err => {
      if (isResolved) return;
      isResolved = true
      clearTimeout(ffmpegWorkTimer)
      reject(new Error(`启动ffmpeg失败: ${err.message}`))
    })
    p.on('close', (code) => {
      if (isResolved) return;
      isResolved = true
      clearTimeout(ffmpegWorkTimer)
      if (code === 0) {
        resolve(tempFile) 
      }else {
        const errMsg = errorString.slice(-300); // 截取尾部错误日志，方便排查
        reject(new Error(`ffmpeg退出码 ${code}: ${errMsg}`));  
      }
    })
    
  })
}

/**
 * 文件转Base64
 */
async function fileToBase64(filePath) {
  const buffer = await fs.readFile(filePath)
  return buffer.toString('base64')
}

/**
 * 工作时段判断：周一至周六 8:00-18:59
 */
function isWorkTime() {
  const now = new Date();
  const day = now.getDay(); 
  const hour = now.getHours();
  return day >= 1 && day <= 6 && hour >= 8 && hour < 19;
}


/**
 * 生成前置空白零宽换行
 */
function getBlankLines(qualifiedTimes) {
  const looptimes = BLANK_LINE_BASE - qualifiedTimes
  if (looptimes <= 0) return ''

  return ('\u200b\r\n').repeat(looptimes)
}


/**
 * 腾讯云CI批量图片审核
 */
function getImageBatchAuditing(inputArray) {
  return new Promise((resolve, reject) => {
    const config = {
      Bucket: 'bucket-1311959039',
      Region: 'ap-guangzhou',
      bizType: '3165ce1a6b0311f19808525400141ffd', // 审核策略
      
    }
    const host = config.Bucket + '.ci.' + config.Region + '.myqcloud.com';
    const url = 'https://' + host + '/image/auditing';
    const body = COS.util.json2xml({
      Request: {
        Input: inputArray,
        Conf: {
          BizType: config.bizType
        }
      }
    })
    cos.request({
      Bucket: config.Bucket,
      Region: config.Region,
      Method: 'POST',
      Url: url,
      Key: '/image/auditing', // * 固定值，必须
      ContentType: 'application/xml', // * 固定值，必须
      Body: body
    }, (err, data) => err ? reject(err) : resolve(data.Response.JobsDetail))
  })
}
