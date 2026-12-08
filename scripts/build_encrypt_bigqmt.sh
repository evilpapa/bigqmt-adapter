#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd -- "${SCRIPT_DIR}/.." && pwd)"
CALLER_PWD="$(pwd)"

DEFAULT_BUILD_OUT="${BIGQMT_BUILD_OUT:-${ROOT_DIR}/src/BIGQMT_VK_DRYRUN_ALL_IN_ONE.py}"
DEFAULT_ENCRYPTED_OUT="${ROOT_DIR}/dist/BIGQMT.py"
DEFAULT_DEST_DIR="${BIGQMT_DEPLOY_DIR:-/mnt/gjzq_qmt_ceshi_new/python}"

BUILD_OUT="${DEFAULT_BUILD_OUT}"
ENCRYPTED_OUT="${DEFAULT_ENCRYPTED_OUT}"
DEST_DIR="${DEFAULT_DEST_DIR}"
CRYPTO_PASSWORD="${BIGQMT_CRYPTO_PASSWORD:-}"
NO_COPY=0
PLAIN=0
RESTART_QMT=0
NO_WAIT=0
TRANSPORT="auto"
SSH_HOST="${BIGQMT_REMOTE_SSH_HOST:-}"
WIN_QMT_DIR="${BIGQMT_REMOTE_QMT_DIR:-}"
TARGET_NAME=""
EXTRA_REMOTE_ARGS=()

usage() {
  cat <<'EOF'
用法: scripts/build_encrypt_bigqmt.sh [选项]

流程:
  1. 在仓库根目录执行 scripts/build_single_file.py 生成单文件策略（支持仿真模式覆写）
  2. 默认调用 scripts/qmt_crypto.py 加密生成 BIGQMT.py（传 --plain 可直接部署明文单文件）
  3. 拷贝到目标 QMT python 目录（默认 /mnt/gjzq_qmt_ceshi_new/python，未挂载时可走 --transport scp）
  4. 可选通过 --restart-qmt 经 SSH 远程重启 Windows QMT，完成策略重新加载

选项:
  --build-out <路径>       单文件策略输出路径（默认: src/BIGQMT_VK_DRYRUN_ALL_IN_ONE.py）
  -o, --output <路径>      本地加密输出路径（默认: dist/BIGQMT.py）
  -d, --dest-dir <目录>    目标拷贝目录（默认: /mnt/gjzq_qmt_ceshi_new/python）
  --target-name <文件名>   目标目录中的策略文件名
  --password <参数>        可选自定义加密参数（默认使用 qmt_crypto.py 兼容 QMT 的默认参数）
  --plain                  跳过加密，直接拷贝明文单文件
  --transport <方式>       拷贝方式：auto / cifs / scp（默认: auto）
  --no-copy                仅本地构建（与加密），不拷贝到目标目录
  --sim / --no-sim         覆写开启/关闭仿真环境（BIGQMT_SIM_ENABLED）
  --sim-cash <金额>        覆写仿真初始资金
  --sim-match-mode <模式>  覆写仿真撮合模式（limit_or_market / instant / pending）
  --sim-t-plus-one         覆写开启仿真 A 股 T+1 限制
  --no-sim-t-plus-one      覆写关闭仿真 A 股 T+1 限制
  --sim-init-from-qmt      启动时从 QMT 账户一次性拷贝初始资金与持仓
  --no-sim-init-from-qmt   使用纯虚拟初始资金与持仓
  --allow-orders           覆写开启远程下单/撤单（BIGQMT_RPC_ALLOW_ORDER_METHODS=1）
  --no-allow-orders        覆写关闭远程下单/撤单
  --adapter <模式>         覆写单文件策略传输模式（pipe / serial / copydata / shm / valkey）
  --restart-qmt            拷贝完成后远程重启 Windows QMT 软件
  --no-wait                配合 --restart-qmt，不等待 FormulaServer 端口就绪
  --ssh-host <主机>        远程 Windows SSH 主机别名/地址（默认: win）
  --win-qmt-dir <目录>     远程 Windows QMT 安装目录（默认: D:\gjzq_qmt_ceshi_new）
  -h, --help               显示此帮助信息

环境变量:
  PYTHON_BIN               指定 Python 解释器（默认优先使用 .venv/bin/python）
  BIGQMT_BUILD_OUT         单文件策略输出路径默认值
  BIGQMT_DEPLOY_DIR        目标拷贝目录默认值
  BIGQMT_CRYPTO_PASSWORD   可选自定义加密参数默认值
  BIGQMT_REMOTE_SSH_HOST   远程 SSH 主机默认值
  BIGQMT_REMOTE_QMT_DIR    远程 Windows QMT 目录默认值
EOF
}

resolve_path() {
  local raw="$1"
  if [[ "${raw}" = /* ]]; then
    printf '%s\n' "${raw}"
  else
    printf '%s/%s\n' "${CALLER_PWD}" "${raw}"
  fi
}

require_arg() {
  local opt="$1"
  local count="$2"
  if [[ "${count}" -lt 2 ]]; then
    echo "错误: 参数 ${opt} 缺少取值" >&2
    exit 2
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --build-out)
      require_arg "$1" "$#"
      BUILD_OUT="$(resolve_path "$2")"
      shift 2
      ;;
    -o|--output)
      require_arg "$1" "$#"
      ENCRYPTED_OUT="$(resolve_path "$2")"
      shift 2
      ;;
    -d|--dest-dir)
      require_arg "$1" "$#"
      DEST_DIR="$(resolve_path "$2")"
      shift 2
      ;;
    --target-name)
      require_arg "$1" "$#"
      TARGET_NAME="$2"
      shift 2
      ;;
    --password)
      require_arg "$1" "$#"
      CRYPTO_PASSWORD="$2"
      shift 2
      ;;
    --transport)
      require_arg "$1" "$#"
      TRANSPORT="$2"
      shift 2
      ;;
    --ssh-host)
      require_arg "$1" "$#"
      SSH_HOST="$2"
      shift 2
      ;;
    --win-qmt-dir)
      require_arg "$1" "$#"
      WIN_QMT_DIR="$2"
      shift 2
      ;;
    --sim|--no-sim|--allow-orders|--no-allow-orders|--sim-t-plus-one|--no-sim-t-plus-one|--sim-init-from-qmt|--no-sim-init-from-qmt)
      EXTRA_REMOTE_ARGS+=("$1")
      shift
      ;;
    --sim-cash|--sim-match-mode|--adapter)
      require_arg "$1" "$#"
      EXTRA_REMOTE_ARGS+=("$1" "$2")
      shift 2
      ;;
    --plain)
      PLAIN=1
      shift
      ;;
    --no-copy)
      NO_COPY=1
      shift
      ;;
    --restart|--restart-qmt)
      RESTART_QMT=1
      shift
      ;;
    --no-wait)
      NO_WAIT=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "错误: 未知参数 $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ -n "${PYTHON_BIN:-}" ]]; then
  PYTHON="${PYTHON_BIN}"
elif [[ -x "${ROOT_DIR}/.venv/bin/python" ]]; then
  PYTHON="${ROOT_DIR}/.venv/bin/python"
elif command -v python3 >/dev/null 2>&1; then
  PYTHON="$(command -v python3)"
else
  echo "错误: 未找到可用的 Python 解释器（请设置 PYTHON_BIN 或先初始化 .venv）" >&2
  exit 1
fi

REMOTE_SCRIPT="${ROOT_DIR}/scripts/remote_qmt.py"
if [[ ! -f "${REMOTE_SCRIPT}" ]]; then
  echo "错误: 未找到远程部署脚本 ${REMOTE_SCRIPT}" >&2
  exit 1
fi

cmd=(
  "${PYTHON}" "${REMOTE_SCRIPT}"
  deploy
  --build-out "${BUILD_OUT}"
  --output "${ENCRYPTED_OUT}"
  --deploy-dir "${DEST_DIR}"
  --transport "${TRANSPORT}"
)
if [[ "${PLAIN}" -eq 1 ]]; then
  cmd+=(--plain)
else
  cmd+=(--encrypt)
fi
if [[ -n "${CRYPTO_PASSWORD}" ]]; then
  cmd+=(--password "${CRYPTO_PASSWORD}")
fi
if [[ -n "${TARGET_NAME}" ]]; then
  cmd+=(--target-name "${TARGET_NAME}")
fi
if [[ "${NO_COPY}" -eq 1 ]]; then
  cmd+=(--no-copy)
fi
if [[ -n "${SSH_HOST}" ]]; then
  cmd+=(--ssh-host "${SSH_HOST}")
fi
if [[ -n "${WIN_QMT_DIR}" ]]; then
  cmd+=(--win-qmt-dir "${WIN_QMT_DIR}")
fi
if [[ "${RESTART_QMT}" -eq 1 ]]; then
  cmd+=(--restart-qmt)
fi
if [[ "${NO_WAIT}" -eq 1 ]]; then
  cmd+=(--no-wait)
fi
if [[ "${#EXTRA_REMOTE_ARGS[@]}" -gt 0 ]]; then
  cmd+=("${EXTRA_REMOTE_ARGS[@]}")
fi

exec "${cmd[@]}"
