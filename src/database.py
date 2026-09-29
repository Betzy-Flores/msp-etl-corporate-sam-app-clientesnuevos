"""
Módulo de acceso a la base de datos Firebird de MicroSIP.

Proporciona la clase ``FirebirdDB`` que encapsula la conexión al servidor
Firebird y expone métodos para ejecutar consultas SQL y recuperar resultados
como tuplas de filas y nombres de columnas, listos para construir DataFrames
de pandas.

Dependencias externas:
    - ``fdb``: driver Python para Firebird (https://pypi.org/project/fdb/).

Autor: Josué Alejandro Ruiz Chimal
Fecha de creación: 2024-09-03
Versión: 1.0.0
"""

import fdb
from config import Config


class FirebirdDB:
    """Abstracción de conexión y ejecución de consultas sobre Firebird.

    Gestiona el ciclo de vida de una conexión a la base de datos Firebird
    de MicroSIP: apertura, ejecución de sentencias SQL (con o sin parámetros)
    y cierre ordenado de la conexión.

    Los parámetros de conexión (host, puerto, ruta de la base de datos,
    usuario, contraseña y juego de caracteres) se leen desde :class:`Config`.

    Ejemplo de uso::

        db = FirebirdDB()
        db.connect()
        filas, columnas = db.execute_query("SELECT * FROM USUARIOS WHERE ROWNUM < 10")
        db.close()

    Atributos:
        connection: Objeto de conexión activo de ``fdb``; ``None`` hasta que
            se llame a :meth:`connect`.
    """

    def __init__(self) -> None:
        """Inicializa la instancia con la conexión en estado ``None``."""
        self.connection = None

    def connect(self) -> None:
        """Abre la conexión con el servidor Firebird usando los parámetros de :class:`Config`.

        Establece ``self.connection`` con el objeto de conexión de ``fdb``.
        En caso de error imprime el mensaje de excepción y deja
        ``self.connection`` en ``None``.

        Raises:
            Exception: Capturada internamente; el error se imprime en consola
                pero no se relanza para no interrumpir el flujo del orquestador.
        """
        try:
            self.connection = fdb.connect(
                host=Config.FIREBIRD_HOST,
                port=Config.FIREBIRD_PORT,
                database=Config.FIREBIRD_DATABASE,
                user=Config.FIREBIRD_USER,
                password=Config.FIREBIRD_PASSWORD,
                charset=Config.CHARSET
            )
            print("Conectado a la base de datos de Candados!")
        except Exception as e:
            print(f"Error al conectarse a la base de datos Candados!: {e}")

    def execute_query(self, query: str):
        """Ejecuta una sentencia SQL sin parámetros y devuelve todas las filas.

        Abre un cursor, ejecuta ``query``, recupera todos los resultados con
        ``fetchall`` y extrae los nombres de columna del descriptor del cursor.
        El cursor se cierra tras la lectura.

        Un error de SQL se **relanza**. La versión anterior devolvía
        ``(None, None)``, y ese sentinel llegaba al transform como un DataFrame
        vacío: la corrida reventaba mucho después con un ``KeyError`` que no
        señalaba la causa real, y en un transform sin columnas obligatorias habría
        podido cargar un dataset vacío a S3 sin que nada fallara.

        Args:
            query (str): Sentencia SQL a ejecutar (solo lectura; no usar para DML).

        Returns:
            tuple: Par ``(result, column_names)`` donde:
                - ``result`` (list[tuple]): Lista de filas devueltas por la consulta.
                - ``column_names`` (list[str]): Nombres de las columnas en el orden
                  en que aparecen en el ``SELECT``.

        Raises:
            Exception: Cualquier error de ejecución de la consulta, tal como lo
                reporta el driver.
        """
        cursor = self.connection.cursor()
        try:
            print("Ejecutando consulta...")
            cursor.execute(query)
            result = cursor.fetchall()
            column_names = [description[0] for description in cursor.description]
            return result, column_names
        except Exception as e:
            print(f"Error al ejecutar la consulta: {e}")
            raise
        finally:
            cursor.close()

    def execute_query_ntb_params(self, query: str, params=None):
        """Ejecuta una sentencia SQL con parámetros posicionales y devuelve todas las filas.

        Idéntico a :meth:`execute_query` pero acepta una tupla de parámetros que
        se sustituyen en los marcadores de posición ``?`` de la sentencia SQL.
        Útil para consultas parametrizadas (fechas, identificadores, etc.) que
        evitan la concatenación directa de valores en el SQL.

        Args:
            query (str): Sentencia SQL con marcadores ``?`` para cada parámetro.
            params (tuple | None): Valores a sustituir en orden. Si es ``None``
                se ejecuta la sentencia sin parámetros.

        Returns:
            tuple: Par ``(result, column_names)`` con la misma semántica que
                :meth:`execute_query`. Devuelve ``(None, None)`` ante cualquier error.
        """
        try:
            cursor = self.connection.cursor()
            print("Ejecutando consulta...")

            if params:
                cursor.execute(query, params)
            else:
                cursor.execute(query)

            result = cursor.fetchall()
            column_names = [description[0] for description in cursor.description]
            cursor.close()
            print("Conexión cerrada...")
            return result, column_names
        except Exception as e:
            print(f"Error al ejecutar la consulta: {e}")
            return None, None

    def close(self) -> None:
        """Cierra la conexión activa con el servidor Firebird.

        Libera los recursos asociados a ``self.connection``. Si la conexión
        ya estaba cerrada o es ``None``, captura la excepción e imprime el
        mensaje de error sin relanzarlo.
        """
        try:
            self.connection.close()
            print("Conexión cerrada correctamente.")
        except Exception as e:
            print(f"Error al cerrar la conexión: {e}")
