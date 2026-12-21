import type OpenAI from 'openai'
import { z } from 'zod'
import { 提交结果函数名 } from '../constants'
import { 中文模型语言包, type 模型语言包 } from '../model-language'
import type { 智能体工具, 解决问题选项 } from '../types'

function 合并元组项列表(原始项列表: unknown[]): Record<string, unknown> {
  let 规范化列表 = 原始项列表.map((项) => 规范化OpenAI兼容JSONSchema(项))
  let 去重映射 = new Map<string, unknown>()
  for (let 项 of 规范化列表) {
    let 键 = JSON.stringify(项)
    if (去重映射.has(键) === false) 去重映射.set(键, 项)
  }
  let 去重列表 = [...去重映射.values()]
  if (去重列表.length === 0) return {}
  if (去重列表.length === 1) {
    let 唯一项 = 去重列表[0]
    if (typeof 唯一项 === 'object' && 唯一项 !== null && Array.isArray(唯一项) === false) {
      return 唯一项 as Record<string, unknown>
    }
    return {}
  }
  return { anyOf: 去重列表 }
}

function 规范化OpenAI兼容JSONSchema(节点: unknown): unknown {
  if (Array.isArray(节点)) {
    return 节点.map((项) => 规范化OpenAI兼容JSONSchema(项))
  }
  if (typeof 节点 !== 'object' || 节点 === null) {
    return 节点
  }

  let 对象 = 节点 as Record<string, unknown>
  let 结果: Record<string, unknown> = {}
  for (let [键, 值] of Object.entries(对象)) {
    if (键 === 'items' && Array.isArray(值)) {
      结果['items'] = 合并元组项列表(值)
      continue
    }
    if (键 === 'prefixItems' && Array.isArray(值)) {
      if (Array.isArray(对象['items']) === false && (typeof 对象['items'] !== 'object' || 对象['items'] === null)) {
        结果['items'] = 合并元组项列表(值)
      }
      if (结果['minItems'] === undefined && 对象['minItems'] === undefined) {
        结果['minItems'] = 值.length
      }
      if (结果['maxItems'] === undefined && 对象['maxItems'] === undefined) {
        结果['maxItems'] = 值.length
      }
      continue
    }
    if (键 === 'additionalItems' && (Array.isArray(对象['items']) || Array.isArray(对象['prefixItems']))) {
      continue
    }
    结果[键] = 规范化OpenAI兼容JSONSchema(值)
  }
  return 结果
}

function 转换Schema为OpenAI兼容JSONSchema(
  schema: z.ZodType,
  自定义JSONSchema?: Record<string, unknown> | undefined,
): Record<string, unknown> {
  let 原始 = 自定义JSONSchema ?? z.toJSONSchema(schema, { target: 'draft-7', unrepresentable: 'any' })
  let 规范化 = 规范化OpenAI兼容JSONSchema(原始)
  if (typeof 规范化 === 'object' && 规范化 !== null && Array.isArray(规范化) === false) {
    return 规范化 as Record<string, unknown>
  }
  return {}
}

export function 构建系统工具与格式说明<T extends z.ZodType>(
  工具列表: 智能体工具[],
  选项: 解决问题选项<T>,
  模型语言包: 模型语言包 = 中文模型语言包,
): string {
  let 片段: string[] = []

  // 工具调用格式说明（当不支持函数调用时）
  if (选项.是否支持函数调用 === false) {
    片段.push(模型语言包.工具调用格式标题(), 模型语言包.工具调用格式说明())
  }

  // 工具使用说明
  if (工具列表.length > 0) {
    片段.push(模型语言包.可用工具标题(), 模型语言包.可用工具说明())
    for (let 工具 of 工具列表) {
      let 描述行 = [`### ${工具.名称}`, 工具.模型描述]
      if (选项.是否支持函数调用 === false) {
        let jsonSchema = 转换Schema为OpenAI兼容JSONSchema(工具.参数Schema, 工具.模型参数JSONSchema)
        描述行.push(
          `${模型语言包.参数形状标题()} (JSON Schema):\n\`\`\`json\n${JSON.stringify(jsonSchema, null, 2)}\n\`\`\``,
        )
      }
      if (工具.模型返回值描述 !== undefined) {
        描述行.push(`${模型语言包.返回值标题()}: ${工具.模型返回值描述}`)
      }
      片段.push(描述行.join('\n'))
    }
  }

  // 最终结果说明
  片段.push(模型语言包.最终结果标题())
  let 提交结果描述 = 模型语言包.最终结果说明(提交结果函数名)
  if (选项.是否支持函数调用 === false) {
    let 结果Schema = 转换Schema为OpenAI兼容JSONSchema(选项.预期结果Schema)
    提交结果描述 += 模型语言包.最终结果格式(选项.预期结果描述, JSON.stringify(结果Schema, null, 2))
  }
  片段.push(提交结果描述)

  return 片段.join('\n\n')
}

export function 构建openai工具列表(
  工具列表: 智能体工具[],
  预期结果Schema: z.ZodType,
  预期结果描述: string,
  模型语言包: 模型语言包 = 中文模型语言包,
): OpenAI.Chat.Completions.ChatCompletionTool[] {
  let openai工具列表: OpenAI.Chat.Completions.ChatCompletionTool[] = []

  // 用户定义的工具
  for (let 工具 of 工具列表) {
    let jsonSchema = 转换Schema为OpenAI兼容JSONSchema(工具.参数Schema, 工具.模型参数JSONSchema)
    openai工具列表.push({
      type: 'function',
      function: { name: 工具.名称, description: 工具.模型描述, parameters: jsonSchema },
    })
  }

  // 提交结果的特殊函数
  let 结果描述 = 预期结果描述
  let 结果Schema = 转换Schema为OpenAI兼容JSONSchema(预期结果Schema)
  openai工具列表.push({
    type: 'function',
    function: {
      name: 提交结果函数名,
      description: 模型语言包.提交结果工具描述(结果描述),
      parameters: 结果Schema,
    },
  })

  return openai工具列表
}
