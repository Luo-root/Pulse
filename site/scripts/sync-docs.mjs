// 同步脚本：把仓库各包的双语 README 转换为 VitePress 页面（单源 = README）。
// 产出目录在 site/.gitignore 中排除，构建时（本地 dev/build 与 CI）重新生成。
// 规则：
//   - README.md    → site/packages/<relDir>/index.md（中文是默认；zh 是 root locale，URL /packages/...）
//     README_en.md → site/en/packages/<relDir>/index.md
//   - 根 README 不收录（站点指南页手工覆盖其内容，避免双份维护）
//   - 剥离首行双语导航行
//   - 链接改写：
//       * 指向其他包 README（README.md / README_en.md）→ 站点路由（显式 _en 后缀指英文站）
//         zh: /packages/<pkg>/    en: /en/packages/<pkg>/（VitePress 渲染时补 base）
//       * 指向站点指南的链接 → 站内路由，源码和设计资料 → GitHub blob 绝对链接
//       * http(s):// 与 #anchor 原样保留
import { deepStrictEqual } from 'node:assert'
import { readdirSync, mkdirSync, writeFileSync, readFileSync, existsSync, rmSync } from 'node:fs'
import { execFileSync } from 'node:child_process'
import { dirname, join, relative, resolve, posix } from 'node:path'
import { fileURLToPath } from 'node:url'

const siteDir = resolve(dirname(fileURLToPath(import.meta.url)), '..')
const repoDir = resolve(siteDir, '..')
const GITHUB = 'https://github.com/Luo-root/pulse/blob/main'

const NAV_LINE = /^\[English\]\(README_en\.md\) \| \[中文\]\(README\.md\)\s*$/

function sourceReadmes() {
  // 源清单遵守 Git ignore；不能把本机验证 worktree / 缓存中的 README 当成包文档。
  // 未提交的修改和未被 ignore 的新包仍可预览。NUL 分隔保留路径里的空格。
  return execFileSync('git', [
    'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--',
    '**/README.md', '**/README_en.md',
  ], { cwd: repoDir, encoding: 'utf8' })
    .split('\0')
    .filter(Boolean)
    .filter(name => !/^(?:site|benchmarks|internal)\//.test(name))
    .map(name => resolve(repoDir, name))
    .filter(name => existsSync(name)) // Git 仍列出尚未提交的删除；工作树里不存在就不生成。
}

// 优先保留围栏和行内代码，否则 NewKey[int]("key") 会被当成链接。
const code = /^ {0,3}(`{3,}|~{3,})[^\n]*\n[\s\S]*?^ {0,3}\1[ \t]*\r?$|(`+)[^`\n]*\2/gm
const link = /(!?)\[((?:[^\]\\\n]|\[[^\]]*\])*)\]\(([^)\s]+)(?:\s+"[^"]*")?\)/
const codeOrLink = new RegExp(`${code.source}|${link.source}`, 'gm')

function rewriteLinks(md, srcRelDir, lang, pageDirs) {
  return md.replace(codeOrLink, (full, fence, inline, bang, text, target) => {
    if (fence || inline) return full
    if (/^(https?:)?\/\//.test(target) || target.startsWith('#') || target.startsWith('mailto:')) {
      return full
    }
    // 剥离锚点，锚点只对站点内路由保留（GitHub 链接保留锚点）
    const [pathPart, ...anchorParts] = target.split('#')
    const anchor = anchorParts.length ? `#${anchorParts.join('#')}` : ''
    // 解析相对路径 → 仓库相对路径
    const absPosix = posix.normalize(posix.join(srcRelDir.replaceAll('\\', '/'), pathPart))
    if (absPosix.startsWith('../')) {
      // 超出仓库根（不应发生）：原样保留
      return full
    }
    const pkgPrefix = lang === 'en' ? '/en/packages/' : '/packages/'
    if (absPosix.startsWith('site/') && absPosix.endsWith('.md')) {
      return `${bang}[${text}](${absPosix.slice('site'.length, -3)}${anchor})`
    }
    const isReadme = /(^|\/)README(_en)?\.md$/.test(absPosix)
    if (isReadme) {
      // 包 README 互引 → 站点路由（根 README → 站点首页）；显式 _en 指向英文站
      const toEn = absPosix.endsWith('README_en.md') || lang === 'en'
      const route = toEn ? '/en/packages/' : '/packages/'
      const dir = posix.dirname(absPosix)
      if (dir === '.') {
        return `${bang}[${text}](${toEn ? '/en/' : '/'}${anchor})`
      }
      return `${bang}[${text}](${route}${dir}/${anchor})`
    }
    // 目录链接（尾斜杠或无扩展名）：目标目录在本语言有站点页 → 站内路由；否则回退 GitHub
    const looksLikeDir = pathPart.endsWith('/') || !/\.[A-Za-z0-9]+$/.test(pathPart)
    if (looksLikeDir) {
      const dir = absPosix.replaceAll('\\', '/').replace(/\/$/, '')
      if (dir !== '.' && pageDirs.has(dir)) {
        return `${bang}[${text}](${pkgPrefix}${dir}/${anchor})`
      }
      return `${bang}[${text}](${GITHUB}/${absPosix}${anchor})`
    }
    if (bang === '!') {
      // 图片：走 GitHub raw（blob 也能渲染，raw 更直接）
      return `${bang}[${text}](https://raw.githubusercontent.com/Luo-root/pulse/main/${absPosix})`
    }
    // 其他文件 → GitHub blob
    return `${bang}[${text}](${GITHUB}/${absPosix}${anchor})`
  })
}

function firstHeading(md) {
  const m = md.match(/^#\s+(.+)$/m)
  return m ? m[1].trim() : null
}

function convert(srcFile, lang, pageDirs) {
  const rel = relative(repoDir, srcFile)
  const relPosix = rel.replaceAll('\\', '/')
  if (relPosix === 'README.md' || relPosix === 'README_en.md') return null // 根 README 跳过
  const base = posix.basename(relPosix)
  if (base !== 'README.md' && base !== 'README_en.md') return null
  // 语言匹配：zh 收 README.md（中文是默认），en 收 README_en.md
  if (lang === 'zh' && base !== 'README.md') return null
  if (lang === 'en' && base !== 'README_en.md') return null

  let md = readFileSync(srcFile, 'utf8')
  const relDir = posix.dirname(relPosix)
  // 剥导航行
  md = md.split('\n').filter((line, i) => !(i === 0 && NAV_LINE.test(line.trim()))).join('\n')
  // 保留正文标题并同步到页面元数据。
  const title = firstHeading(md) ?? relDir
  const rewritten = rewriteLinks(md, relDir, lang, pageDirs)
  deepStrictEqual(rewritten.match(code), md.match(code), `${relPosix} 的链接转换改变了代码示例`)
  const fm = `---\ntitle: "${title.replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"\n---\n\n`
  // zh 是 root locale：页面落在 site/packages/...（URL /packages/...）；en 落在 site/en/packages/...
  const dest = join(siteDir, lang === 'en' ? 'en' : '.', 'packages', relDir, 'index.md')
  mkdirSync(dirname(dest), { recursive: true })
  writeFileSync(dest, fm + rewritten, 'utf8')
  return dest
}

// ---- 第一步：收集双语 README 目录清单（供目录链接的站内路由判定）----
const readmeByLang = { zh: new Map(), en: new Map() } // relDir → srcFile
for (const f of sourceReadmes()) {
  const rel = relative(repoDir, f).replaceAll('\\', '/')
  if (rel === 'README.md' || rel === 'README_en.md') continue // 根 README 不收录
  const base = posix.basename(rel)
  if (base === 'README.md') readmeByLang.zh.set(posix.dirname(rel), f)
  else if (base === 'README_en.md') readmeByLang.en.set(posix.dirname(rel), f)
}

let n = 0
// 先清理旧生成物（防落点调整 / 源 README 删除后的残留）——保留手写的 packages/index.md 总览页
function cleanGenerated(dir) {
  if (!existsSync(dir)) return
  for (const name of readdirSync(dir)) {
    const p = join(dir, name)
    if (name === 'index.md') continue // 手写总览页不动
    rmSync(p, { recursive: true, force: true })
  }
}
cleanGenerated(join(siteDir, 'packages'))
cleanGenerated(join(siteDir, 'en', 'packages'))
for (const lang of ['zh', 'en']) {
  const pageDirs = new Set(readmeByLang[lang].keys())
  for (const [, f] of readmeByLang[lang]) {
    if (convert(f, lang, pageDirs)) n++
  }
}
console.log(`sync-docs: wrote ${n} pages from repo READMEs`)
