# Prepara la terminal para trabajar en el proyecto (zsh o bash).
# Uso:  source entorno.sh

# Carpeta donde está este fichero (BASH_SOURCE en bash, $0 en zsh)
PROYECTO="$(cd "$(dirname "${BASH_SOURCE:-$0}")" && pwd)"

# Java 17 de Homebrew (no está en el PATH del sistema)
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"

# Entorno virtual de Python
. "$PROYECTO/.venv/bin/activate"

# Variables de .env (set -a hace que se exporten)
set -a
. "$PROYECTO/.env"
set +a

# Spark en local: mismo Python que el entorno virtual y red solo local
export PYSPARK_PYTHON="$PROYECTO/.venv/bin/python"
export SPARK_LOCAL_IP=127.0.0.1
