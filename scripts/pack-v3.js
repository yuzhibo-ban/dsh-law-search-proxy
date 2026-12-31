// 打包 <BACKUP_DIR>\DSH_Law_Backup_final-20261217-v3.zip（只读收集 + 写入 zip，不改任何源文件）
const fs = require('fs');
const path = require('path');
const { execFileSync } = require('child_process');

// 备份目录占位符：默认 YOUR_BACKUP_DIR，可通过环境变量 BACKUP_DIR 覆盖
const BACKUP_DIR = process.env.BACKUP_DIR || 'YOUR_BACKUP_DIR';
const OUT = path.join(BACKUP_DIR, 'DSH_Law_Backup_final-20261217-v3.zip');
const PROXY = __dirname;
const PROFILE = path.join(process.env.USERPROFILE, '.dsh', 'profiles', 'desktop');
const PPT_PKG = path.join(PROFILE, 'node_modules', 'dsh-ppt', 'cordis.patch.yml');
const SKILL_PPT_REF = path.join(PROFILE, 'node_modules', 'dsh-ppt', 'docs', 'REFERENCE.zh.md');

const items = [
  [path.join(PROFILE, 'cordis.patch.yml'), 'cordis.patch.yml'],
  [path.join(PROFILE, 'package.json'), 'profile/package.json'],
  [path.join(PROFILE, 'package-lock.json'), 'package-lock.json'],
  [path.join(PROFILE, 'pnpm-workspace.yaml'), 'pnpm-workspace.yaml'],
  [path.join(PROFILE, 'node_modules', 'dsh-ppt', 'cordis.patch.yml'), 'plugins/dsh-ppt/cordis.patch.yml'],
  [path.join(PROFILE, 'node_modules', 'dsh-ppt', 'docs', 'REFERENCE.zh.md'), 'plugins/dsh-ppt/REFERENCE.zh.md'],
  [path.join(PROXY, 'dsh-search-proxy.js'), 'dsh-search-proxy.js'],
  [path.join(PROXY, 'config', 'proxy-settings.json'), 'config/proxy-settings.json'],
  [path.join(PROXY, 'config', 'job-intel.json'), 'config/job-intel.json'],
  [path.join(PROXY, 'config', 'npc-cache.json'), 'config/npc-cache.json'],
  [path.join(PROXY, 'config', 'npc-setting.json'), 'config/npc-setting.json'],
  [path.join(PROXY, 'restart-proxy.ps1'), 'restart-proxy.ps1'],
  [path.join(PROXY, 'start-proxy.vbs'), 'start-proxy.vbs'],
  [path.join(PROXY, 'view-log.ps1'), 'view-log.ps1'],
  [path.join(PROXY, 'test-upstream-auth.js'), 'test-upstream-auth.js'],
  [path.join(PROXY, 'README-回退上游直连.md'), 'README-回退上游直连.md'],
  [path.join(PROXY, 'pack-v3.js'), 'pack-v3.js'],
  [path.join(BACKUP_DIR, 'restore.ps1'), 'restore.ps1'],
  [path.join(BACKUP_DIR, 'DSHSearchProxy_Task.xml'), 'DSHSearchProxy_Task.xml'],
  [path.join(BACKUP_DIR, 'DSH_Law_Backup_最终交接文档.md'), 'docs/DSH_Law_Backup_最终交接文档.md'],
  [path.join(BACKUP_DIR, 'pre-v3-20261217', 'cordis.patch.yml'), 'rollback/pre-v3-20261217/cordis.patch.yml'],
  [path.join(BACKUP_DIR, 'pre-v3-20261217', 'dsh-search-proxy.js'), 'rollback/pre-v3-20261217/dsh-search-proxy.js'],
  [path.join(BACKUP_DIR, 'docs-preset-backup-20261217-1720', 'cordis.patch.yml'), 'rollback/docs-preset-backup-20261217-1720/cordis.patch.yml'],
];

const missing = [];
const present = [];
for (const [src, dst] of items) {
  try { if (fs.statSync(src).isFile()) present.push([src, dst]); else missing.push(dst); }
  catch { missing.push(dst); }
}

// 用 PowerShell 的 Compress-Archive 打包（Windows 原生 zip），显式列出条目，避免整目录带入日志
const staging = path.join(require('os').tmpdir(), 'dsh-v3-stage-' + Date.now());
fs.mkdirSync(staging, { recursive: true });
for (const [src, dst] of present) {
  const out = path.join(staging, dst);
  fs.mkdirSync(path.dirname(out), { recursive: true });
  fs.copyFileSync(src, out);
}

if (fs.existsSync(OUT)) fs.unlinkSync(OUT);
execFileSync('powershell', ['-NoProfile', '-Command',
  `Compress-Archive -Path '${staging}\\*' -DestinationPath '${OUT}' -CompressionLevel Optimal -Force`], { stdio: 'inherit' });
fs.rmSync(staging, { recursive: true, force: true });

const st = fs.statSync(OUT);
const sha = execFileSync('powershell', ['-NoProfile', '-Command', `(Get-FileHash -Algorithm SHA256 -Path '${OUT}').Hash`]).toString().trim();
console.log(JSON.stringify({ zip: OUT, bytes: st.size, sha256: sha, files: present.length, missing }, null, 2));
