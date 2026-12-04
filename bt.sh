# Baton launcher for zsh and bash. Source it from ~/.zshrc or ~/.bashrc (`bt install` adds this line):
#     . /path/to/baton/bt.sh /path/to/baton /path/to/python3     # the two arguments are optional
#
# Defines one function, `bt`, the counterpart of bt.ps1: `bt [worktree] [-Vendor x] [-Fresh] [-DryRun] ...`,
# `bt switch`, `bt <subcommand> ...`. All of it is done by `bt.py shell` (baton/shell.py); this file only does what
# Python cannot: it ends *this shell* after a confirmed context retirement, and only then.
#
# Works in zsh and bash. Keep this file ASCII with LF line endings (.gitattributes pins that).

# Where baton is: the first argument (written by `bt install`), else the directory of this file.
__baton_home=${1-}
if [ -z "$__baton_home" ]; then
    __baton_src=
    if [ -n "${BASH_VERSION-}" ]; then
        __baton_src=${BASH_SOURCE[0]}
    elif [ -n "${ZSH_VERSION-}" ]; then
        eval '__baton_src=${(%):-%x}'   # eval: bash must never parse zsh-only syntax
    fi
    __baton_home=$(cd "$(dirname "$__baton_src")" && pwd)
    unset __baton_src
fi

# The Python that `bt install` recorded (second argument), else $BATON_PYTHON, else python3.
__baton_python=${2-}
if [ -z "$__baton_python" ]; then
    __baton_python=${BATON_PYTHON:-python3}
fi

bt() {
    local __bt_flag __bt_rc __bt_word
    # bt.py cannot exit this shell. It writes the word "retired" to this file when the retire marker of this very
    # invocation says so; any other content, and any exit code of the agent CLI, just comes back as a status.
    __bt_flag=$(mktemp "${TMPDIR:-/tmp}/baton-shell.XXXXXX") || {
        echo "bt: cannot create a temporary file" >&2
        return 1
    }
    # The variable is set for this one command only: bt.py removes it before it starts the CLI.
    BATON_SHELL_EXIT_FILE=$__bt_flag "$__baton_python" "$__baton_home/bt.py" shell "$@"
    __bt_rc=$?
    __bt_word=$(cat "$__bt_flag" 2>/dev/null)
    rm -f "$__bt_flag"
    if [ "$__bt_word" = "retired" ]; then
        exit 0
    fi
    return "$__bt_rc"
}
