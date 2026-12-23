import type OpenAI from 'openai'
import { 转换为模型消息 } from './message-serialization'
import type { 模型用量, 消息, 累积工具调用 } from './types'

/** 模型不支持原生函数调用时, 预填在助手消息里的引导前缀, 让模型以 JSON 形式写出工具调用 */
export let 工具调用引导前缀 = '```json\n{"type": "function", "function": {"name":'

export let 默认最大并发 = 5
export let 默认最多重试次数 = 3
let 默认重试基础延迟毫秒 = 1000

export type 流式请求事件 =
  | { 类型: '原始请求配置'; 配置: OpenAI.Chat.Completions.ChatCompletionCreateParamsStreaming }
  | { 类型: '文本片段'; 内容: string }
  | { 类型: '工具调用参数片段'; 工具调用索引: number; id: string; 工具名称: string; 片段: string; 已累积参数: string }
  | { 类型: '重试'; 次数: number; 原因: string }

export type 流式请求选项 = {
  openai客户端: OpenAI
  模型名称: string
  消息列表: 消息[]
  工具列表?: OpenAI.Chat.Completions.ChatCompletionTool[] | undefined
  /** 观察请求过程的回调; 回调抛错只记录到控制台, 不中断请求 */
  回调?: ((事件: 流式请求事件) => Promise<void>) | undefined
  中断信号?: AbortSignal | undefined
  /** 是否支持原生函数调用, 默认 true; 为 false 时不发送工具定义 */
  是否支持函数调用?: boolean | undefined
  /** 是否使用引导前缀, 默认 true, 只在 是否支持函数调用=false 时生效 */
  是否使用引导前缀?: boolean | undefined
  最大输出token?: number | undefined
  温度?: number | undefined
  核采样?: number | undefined
  存在惩罚?: number | undefined
  频率惩罚?: number | undefined
  /** 同一 OpenAI 客户端允许的最大并发请求数, 默认 5 */
  最大并发?: number | undefined
  /** 遇到网络/流中断或 429/5xx 等瞬时错误时的最多重试次数, 默认 3 */
  最多重试次数?: number | undefined
  /** 重试指数退避的基础延迟毫秒数, 默认 1000 */
  重试基础延迟毫秒?: number | undefined
  /** 合并进请求体的模型商私有参数, 由调用方先用 校验并复制额外请求参数 校验 */
  额外请求参数?: Record<string, unknown> | undefined
  /** 消息上不发给模型商的字段名 */
  内部字段?: ReadonlySet<string> | undefined
}

export type 流式请求结果 = {
  /** 使用引导前缀时, 已补回前缀的完整文本 */
  完整文本: string
  /** 模型实际返回的文本, 不含补回的引导前缀 */
  原始完整文本: string
  工具调用列表: 累积工具调用[]
  已中断: boolean
  用量: 模型用量
}

class 并发信号量 {
  private 上限: number
  private 运行数 = 0
  private readonly 等待队列: Array<() => void> = []

  public constructor(上限: number) {
    this.上限 = Math.max(1, Math.floor(上限))
  }

  public 更新上限(新上限: number): void {
    this.上限 = Math.max(1, Math.floor(新上限))
    this.唤醒等待者()
  }

  public async 获取(中断信号?: AbortSignal): Promise<() => void> {
    if (中断信号?.aborted === true) {
      throw new DOMException('请求已取消', 'AbortError')
    }
    if (this.运行数 < this.上限) {
      this.运行数++
      return this.构造释放函数()
    }
    return new Promise<() => void>((resolve, reject) => {
      let 已处理 = false
      let 唤醒 = (): void => {
        if (已处理) return
        已处理 = true
        中断信号?.removeEventListener('abort', 取消处理)
        this.运行数++
        resolve(this.构造释放函数())
      }
      let 取消处理 = (): void => {
        if (已处理) return
        已处理 = true
        let 索引 = this.等待队列.indexOf(唤醒)
        if (索引 !== -1) this.等待队列.splice(索引, 1)
        reject(new DOMException('请求已取消', 'AbortError'))
      }
      this.等待队列.push(唤醒)
      中断信号?.addEventListener('abort', 取消处理, { once: true })
    })
  }

  private 构造释放函数(): () => void {
    let 已释放 = false
    return (): void => {
      if (已释放) return
      已释放 = true
      this.运行数 = Math.max(0, this.运行数 - 1)
      this.唤醒等待者()
    }
  }

  private 唤醒等待者(): void {
    while (this.运行数 < this.上限 && this.等待队列.length > 0) {
      let 下一个 = this.等待队列.shift()
      下一个?.()
    }
  }
}

let 客户端信号量表 = new WeakMap<OpenAI, 并发信号量>()

function 获得并发信号量(客户端: OpenAI, 最大并发: number): 并发信号量 {
  let 已有 = 客户端信号量表.get(客户端)
  if (已有 === undefined) {
    let 新建 = new 并发信号量(最大并发)
    客户端信号量表.set(客户端, 新建)
    return 新建
  }
  已有.更新上限(最大并发)
  return 已有
}

async function 通知(回调: 流式请求选项['回调'], 事件: 流式请求事件): Promise<void> {
  if (回调 === undefined) return
  try {
    await 回调(事件)
  } catch (e) {
    console.error(`[ai-call] 回调处理 ${事件.类型} 时出错:`, e)
  }
}

function 是中断错误(错误: unknown, 中断信号: AbortSignal | undefined): boolean {
  if (中断信号?.aborted === true) return true
  if (错误 instanceof Error === false) return false
  return (
    错误.name === 'AbortError' ||
    错误.name === 'APIUserAbortError' ||
    错误.message.includes('abort') ||
    错误.message.includes('aborted')
  )
}

function 提取错误码(错误: unknown): string | undefined {
  if (typeof 错误 !== 'object' || 错误 === null) return undefined
  let 记录 = 错误 as { code?: unknown; cause?: unknown }
  if (typeof 记录.code === 'string') return 记录.code
  if (typeof 记录.cause === 'object' && 记录.cause !== null) {
    let 原因 = 记录.cause as { code?: unknown }
    if (typeof 原因.code === 'string') return 原因.code
  }
  return undefined
}

function 是可重试错误(错误: unknown, 中断信号: AbortSignal | undefined): boolean {
  if (是中断错误(错误, 中断信号)) return false
  if (typeof 错误 === 'object' && 错误 !== null && 'status' in 错误) {
    let 状态码 = (错误 as { status?: unknown }).status
    if (typeof 状态码 === 'number') {
      return 状态码 === 408 || 状态码 === 409 || 状态码 === 429 || 状态码 >= 500
    }
  }
  let 错误码 = 提取错误码(错误)
  if (
    错误码 !== undefined &&
    [
      'ECONNRESET',
      'ETIMEDOUT',
      'ECONNREFUSED',
      'EPIPE',
      'ENOTFOUND',
      'EAI_AGAIN',
      'UND_ERR_SOCKET',
      'UND_ERR_BODY_TIMEOUT',
      'UND_ERR_HEADERS_TIMEOUT',
      'UND_ERR_CONNECT_TIMEOUT',
    ].includes(错误码)
  ) {
    return true
  }
  if (错误 instanceof Error) {
    let 信息 = 错误.message.toLowerCase()
    return (
      信息.includes('terminated') ||
      信息.includes('econnreset') ||
      信息.includes('etimedout') ||
      信息.includes('fetch failed') ||
      信息.includes('socket') ||
      信息.includes('network') ||
      信息.includes('timeout') ||
      错误 instanceof SyntaxError
    )
  }
  return false
}

async function 等待重试延迟(毫秒: number, 中断信号?: AbortSignal): Promise<void> {
  if (毫秒 <= 0) return
  if (中断信号?.aborted === true) throw new DOMException('请求已取消', 'AbortError')
  await new Promise<void>((resolve, reject) => {
    let 定时器: ReturnType<typeof setTimeout> | null = null
    let 取消处理 = (): void => {
      if (定时器 !== null) clearTimeout(定时器)
      reject(new DOMException('请求已取消', 'AbortError'))
    }
    定时器 = setTimeout(() => {
      中断信号?.removeEventListener('abort', 取消处理)
      resolve()
    }, 毫秒)
    中断信号?.addEventListener('abort', 取消处理, { once: true })
  })
}

function 拆分粘连JSON(载荷: string): OpenAI.Chat.Completions.ChatCompletionChunk[] {
  let 结果: OpenAI.Chat.Completions.ChatCompletionChunk[] = []
  let 深度 = 0
  let 在字符串内 = false
  let 转义中 = false
  let 起点 = -1

  for (let 下标 = 0; 下标 < 载荷.length; 下标++) {
    let 字符 = 载荷[下标]
    if (转义中) {
      转义中 = false
      continue
    }
    if (在字符串内) {
      if (字符 === '\\') 转义中 = true
      else if (字符 === '"') 在字符串内 = false
      continue
    }
    if (字符 === '"') {
      在字符串内 = true
      continue
    }
    if (字符 === '{') {
      if (深度 === 0) 起点 = 下标
      深度++
    } else if (字符 === '}') {
      深度--
      if (深度 === 0 && 起点 !== -1) {
        结果.push(JSON.parse(载荷.slice(起点, 下标 + 1)) as OpenAI.Chat.Completions.ChatCompletionChunk)
        起点 = -1
      }
    }
  }

  if (结果.length === 0 || 深度 !== 0) {
    throw new SyntaxError(`无法解析粘连的 SSE JSON 载荷: ${载荷}`)
  }
  return 结果
}

function 解析SSE行(原始行: string): OpenAI.Chat.Completions.ChatCompletionChunk[] {
  let 行 = 原始行.replace(/\r$/, '')
  if (行 === '' || 行.startsWith(':') || 行.startsWith('data:') === false) return []
  let 载荷 = 行.slice(5).trimStart()
  if (载荷 === '' || 载荷 === '[DONE]') return []
  try {
    return [JSON.parse(载荷) as OpenAI.Chat.Completions.ChatCompletionChunk]
  } catch {
    return 拆分粘连JSON(载荷)
  }
}

async function* 解析SSE流(
  响应体: ReadableStream<Uint8Array>,
): AsyncGenerator<OpenAI.Chat.Completions.ChatCompletionChunk> {
  let 解码器 = new TextDecoder()
  let 读取器 = 响应体.getReader()
  let 缓冲区 = ''

  try {
    while (true) {
      let { done, value } = await 读取器.read()
      if (done) break
      缓冲区 += 解码器.decode(value, { stream: true })
      let 换行位置 = 缓冲区.indexOf('\n')
      while (换行位置 !== -1) {
        let 原始行 = 缓冲区.slice(0, 换行位置)
        缓冲区 = 缓冲区.slice(换行位置 + 1)
        for (let chunk of 解析SSE行(原始行)) yield chunk
        换行位置 = 缓冲区.indexOf('\n')
      }
    }
    缓冲区 += 解码器.decode()
    if (缓冲区.length > 0) {
      for (let chunk of 解析SSE行(缓冲区)) yield chunk
    }
  } finally {
    读取器.releaseLock()
  }
}

/** 发出一次流式请求, 内置客户端级并发限流与网络/流中断重试; 中断时返回已收到的部分, 其他错误照常抛出 */
export async function 流式请求(选项: 流式请求选项): Promise<流式请求结果> {
  let 是否支持函数调用 = 选项.是否支持函数调用 ?? true
  let 使用引导前缀 = 是否支持函数调用 === false && 选项.是否使用引导前缀 !== false
  let 最大并发 = 选项.最大并发 ?? 默认最大并发
  let 最多重试次数 = Math.max(0, Math.floor(选项.最多重试次数 ?? 默认最多重试次数))
  let 基础延迟毫秒 = Math.max(0, 选项.重试基础延迟毫秒 ?? 默认重试基础延迟毫秒)
  let 信号量 = 获得并发信号量(选项.openai客户端, 最大并发)

  let 完整文本 = ''
  let 工具调用映射 = new Map<number, 累积工具调用>()
  let 已中断 = false
  let 用量: 模型用量 = {}

  let 实际工具列表 = 是否支持函数调用 === false ? [] : (选项.工具列表 ?? [])
  let 实际消息列表: 消息[] = 使用引导前缀
    ? [...选项.消息列表, { role: 'assistant', content: 工具调用引导前缀 }]
    : 选项.消息列表

  // 额外请求参数放在最前, 库自己管理的字段和按次传的采样参数都在它之后写入, 不会被覆盖
  let 请求配置: OpenAI.Chat.Completions.ChatCompletionCreateParamsStreaming = {
    ...选项.额外请求参数,
    model: 选项.模型名称,
    messages: 实际消息列表.map((消息) => 转换为模型消息(消息, 选项.内部字段)),
    stream: true,
    stream_options: { include_usage: true },
  }
  if (选项.最大输出token !== undefined) 请求配置.max_tokens = 选项.最大输出token
  if (选项.温度 !== undefined) 请求配置.temperature = 选项.温度
  if (选项.核采样 !== undefined) 请求配置.top_p = 选项.核采样
  if (选项.存在惩罚 !== undefined) 请求配置.presence_penalty = 选项.存在惩罚
  if (选项.频率惩罚 !== undefined) 请求配置.frequency_penalty = 选项.频率惩罚
  if (实际工具列表.length > 0) 请求配置.tools = 实际工具列表

  await 通知(选项.回调, { 类型: '原始请求配置', 配置: 请求配置 })

  for (let 重试次数 = 0; ; 重试次数++) {
    完整文本 = ''
    工具调用映射.clear()
    用量 = {}
    let 释放许可: (() => void) | null = null

    try {
      释放许可 = await 信号量.获取(选项.中断信号)
      let 创建Promise = 选项.openai客户端.chat.completions.create(请求配置, { signal: 选项.中断信号 })
      let 流式响应: AsyncIterable<OpenAI.Chat.Completions.ChatCompletionChunk>
      if (typeof (创建Promise as { asResponse?: unknown }).asResponse === 'function') {
        let 响应 = await (创建Promise as { asResponse: () => Promise<Response> }).asResponse()
        if (响应.body === null) throw new Error('流式响应体为空')
        流式响应 = 解析SSE流(响应.body)
      } else {
        流式响应 = await 创建Promise
      }

      for await (let chunk of 流式响应) {
        if (chunk.usage !== undefined && chunk.usage !== null) {
          let 缓存命中token数 = chunk.usage.prompt_tokens_details?.cached_tokens
          用量 = {
            输入token数: chunk.usage.prompt_tokens,
            输出token数: chunk.usage.completion_tokens,
            ...(缓存命中token数 !== undefined ? { 缓存命中token数 } : {}),
          }
        }
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
        if (chunk.choices === undefined || chunk.choices === null || chunk.choices.length === 0) continue
        let delta = chunk.choices[0]?.delta
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition
        if (delta === undefined || delta === null) continue

        let 文本片段 = delta.content ?? null
        if (文本片段 !== null) {
          完整文本 += 文本片段
          await 通知(选项.回调, { 类型: '文本片段', 内容: 文本片段 })
        }

        for (let 片段 of delta.tool_calls ?? []) {
          let 当前条目 = 工具调用映射.get(片段.index)
          if (当前条目 === undefined) {
            当前条目 = {
              id: 片段.id ?? '',
              名称: 片段.function?.name ?? '',
              参数片段: 片段.function?.arguments ?? '',
            }
            工具调用映射.set(片段.index, 当前条目)
          } else {
            if (片段.function?.name !== undefined) 当前条目.名称 += 片段.function.name
            if (片段.function?.arguments !== undefined) 当前条目.参数片段 += 片段.function.arguments
          }
          let 新参数片段 = 片段.function?.arguments ?? ''
          if (新参数片段 !== '') {
            await 通知(选项.回调, {
              类型: '工具调用参数片段',
              工具调用索引: 片段.index,
              id: 当前条目.id,
              工具名称: 当前条目.名称,
              片段: 新参数片段,
              已累积参数: 当前条目.参数片段,
            })
          }
        }
      }
      break
    } catch (错误) {
      释放许可?.()
      释放许可 = null
      if (是中断错误(错误, 选项.中断信号)) {
        已中断 = true
        break
      }
      if (重试次数 < 最多重试次数 && 是可重试错误(错误, 选项.中断信号)) {
        let 原因 = 错误 instanceof Error ? 错误.message : String(错误)
        await 通知(选项.回调, { 类型: '重试', 次数: 重试次数 + 1, 原因 })
        await 等待重试延迟(基础延迟毫秒 * 2 ** 重试次数, 选项.中断信号)
        continue
      }
      throw 错误
    } finally {
      释放许可?.()
    }
  }

  let 原始完整文本 = 完整文本
  if (使用引导前缀 === true && 完整文本.trim().startsWith(工具调用引导前缀) === false) {
    完整文本 = 工具调用引导前缀 + 完整文本
  }

  return { 完整文本, 原始完整文本, 工具调用列表: Array.from(工具调用映射.values()), 已中断, 用量 }
}
