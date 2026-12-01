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

usage() {
  cat <<'EOF'
用法: scripts/build_encrypt_bigqmt.sh [选项]

流程:
  1. 在仓库根目录执行 tools/build_single_file.py 生成单文件策略
  2. 调用 scripts/qmt_crypto.py 加密生成 BIGQMT.py
  3. 拷贝 BIGQMT.py 到目标 QMT python 目录（默认 /mnt/gjzq_qmt_ceshi_new/python）

选项:
  --build-out <路径>   单文件策略输出路径（默认: src/BIGQMT_VK_DRYRUN_ALL_IN_ONE.py）
  -o, --output <路径>  本地加密输出路径（默认: dist/BIGQMT.py）
  -d, --dest-dir <目录> 目标拷贝目录（默认: /mnt/gjzq_qmt_ceshi_new/python）
  --password <参数>    可选自定义加密参数（默认使用 qmt_crypto.py 兼容 QMT 的默认参数）
  --no-copy            仅本地构建并加密，不拷贝到目标目录
  -h, --help           显示此帮助信息

环境变量:
  PYTHON_BIN             指定 Python 解释器（默认优先使用 .venv/bin/python）
  BIGQMT_BUILD_OUT       单文件策略输出路径默认值
  BIGQMT_DEPLOY_DIR      目标拷贝目录默认值
  BIGQMT_CRYPTO_PASSWORD 可选自定义加密参数默认值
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
    --password)
      require_arg "$1" "$#"
      CRYPTO_PASSWORD="$2"
      shift 2
      ;;
    --no-copy)
      NO_COPY=1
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

BUILD_SCRIPT="${ROOT_DIR}/tools/build_single_file.py"
CRYPTO_SCRIPT="${ROOT_DIR}/scripts/qmt_crypto.py"

if [[ ! -f "${BUILD_SCRIPT}" ]]; then
  echo "错误: 未找到构建脚本 ${BUILD_SCRIPT}" >&2
  exit 1
fi

if [[ ! -f "${CRYPTO_SCRIPT}" ]]; then
  echo "错误: 未找到加密脚本 ${CRYPTO_SCRIPT}" >&2
  exit 1
fi

mkdir -p "$(dirname -- "${BUILD_OUT}")" "$(dirname -- "${ENCRYPTED_OUT}")"

echo "[1/3] 构建单文件策略: ${BUILD_OUT}"
(
  cd "${ROOT_DIR}"
  BIGQMT_BUILD_OUT="${BUILD_OUT}" "${PYTHON}" "${BUILD_SCRIPT}"
)

echo "[2/3] 加密生成策略文件: ${ENCRYPTED_OUT}"
encrypt_cmd=(
  "${PYTHON}" "${CRYPTO_SCRIPT}"
  encrypt
  -f "${BUILD_OUT}"
  -o "${ENCRYPTED_OUT}"
  --force
)
if [[ -n "${CRYPTO_PASSWORD}" ]]; then
  encrypt_cmd+=(--password "${CRYPTO_PASSWORD}")
fi
"${encrypt_cmd[@]}"

if [[ "${NO_COPY}" -eq 1 ]]; then
  echo "[3/3] 已跳过拷贝（--no-copy），加密文件位于: ${ENCRYPTED_OUT}"
  exit 0
fi

if [[ ! -d "${DEST_DIR}" ]]; then
  echo "错误: 目标目录不存在或未挂载: ${DEST_DIR}" >&2
  exit 1
fi

TARGET_FILE="${DEST_DIR}/$(basename -- "${ENCRYPTED_OUT}")"
echo "[3/3] 拷贝到目标目录: ${TARGET_FILE}"
cp -f "${ENCRYPTED_OUT}" "${TARGET_FILE}"

echo "完成: ${TARGET_FILE} ($(wc -c < "${TARGET_FILE}") 字节)"
