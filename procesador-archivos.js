const fs = require("fs").promises;
const fsSync = require("fs");
const path = require("path");
const { Transform } = require("stream");

class ProcesadorArchivos {
  constructor(directorioBase = "./archivos") {
    this.directorioBase = directorioBase;
  }

  // Crear estructura de directorios
  async inicializar() {
    try {
      await fs.mkdir(this.directorioBase, { recursive: true });
      await fs.mkdir(path.join(this.directorioBase, "procesados"), {
        recursive: true,
      });
      await fs.mkdir(path.join(this.directorioBase, "errores"), {
        recursive: true,
      });
      console.log("✅ Estructura de directorios creada");
    } catch (error) {
      console.error("❌ Error creando estructura:", error.message);
    }
  }

  // Procesar archivo de texto (contar palabras)
  async procesarArchivoTexto(rutaArchivo) {
    try {
      const contenido = await fs.readFile(rutaArchivo, "utf8");
      const estadisticas = {
        palabras: contenido.split(/\s+/).filter((p) => p.length > 0).length,
        caracteres: contenido.length,
        lineas: contenido.split("\n").length,
        ruta: rutaArchivo,
      };

      // Guardar estadísticas
      const nombreBase = path.basename(rutaArchivo, path.extname(rutaArchivo));
      const rutaEstadisticas = path.join(
        this.directorioBase,
        "procesados",
        `${nombreBase}-stats.json`
      );
      await fs.writeFile(
        rutaEstadisticas,
        JSON.stringify(estadisticas, null, 2)
      );

      console.log(
        `✅ Archivo ${nombreBase} procesado: ${estadisticas.palabras} palabras`
      );
      return estadisticas;
    } catch (error) {
      await this.moverAErrores(rutaArchivo, error.message);
      throw error;
    }
  }

  // Convertir archivo a mayúsculas usando streams
  convertirAMayusculas(rutaEntrada, rutaSalida) {
    return new Promise((resolve, reject) => {
      const transformStream = new Transform({
        transform(chunk, encoding, callback) {
          const mayusculas = chunk.toString().toUpperCase();
          this.push(mayusculas);
          callback();
        },
      });

      const readable = fsSync.createReadStream(rutaEntrada, {
        encoding: "utf8",
      });
      const writable = fsSync.createWriteStream(rutaSalida);

      readable.pipe(transformStream).pipe(writable);

      writable.on("finish", () => {
        console.log(`✅ Archivo convertido a mayúsculas: ${rutaSalida}`);
        resolve(rutaSalida);
      });

      writable.on("error", reject);
      readable.on("error", reject);
    });
  }

  // Copiar archivo usando streams
  copiarArchivoStreams(rutaOrigen, rutaDestino) {
    return new Promise((resolve, reject) => {
      const readable = fsSync.createReadStream(rutaOrigen);
      const writable = fsSync.createWriteStream(rutaDestino);

      readable.pipe(writable);

      writable.on("finish", () => {
        console.log(`✅ Archivo copiado: ${rutaDestino}`);
        resolve(rutaDestino);
      });

      writable.on("error", reject);
      readable.on("error", reject);
    });
  }

  // Mover archivo a carpeta de errores
  async moverAErrores(rutaArchivo, mensajeError) {
    try {
      const nombreArchivo = path.basename(rutaArchivo);
      const rutaError = path.join(
        this.directorioBase,
        "errores",
        nombreArchivo
      );

      await fs.rename(rutaArchivo, rutaError);

      // Crear archivo de error
      const rutaLogError = path.join(
        this.directorioBase,
        "errores",
        `${nombreArchivo}.error.log`
      );
      await fs.writeFile(
        rutaLogError,
        `Error: ${mensajeError}\nFecha: ${new Date().toISOString()}`
      );

      console.log(`📁 Archivo movido a errores: ${nombreArchivo}`);
    } catch (error) {
      console.error("❌ Error moviendo archivo a errores:", error.message);
    }
  }

  // Procesar directorio completo
  async procesarDirectorio(rutaDirectorio) {
    try {
      const archivos = await fs.readdir(rutaDirectorio);
      const archivosTxt = archivos.filter(
        (archivo) => archivo.endsWith(".txt") || archivo.endsWith(".md")
      );

      console.log(`📂 Procesando ${archivosTxt.length} archivos de texto...`);

      const resultados = [];
      for (const archivo of archivosTxt) {
        const rutaCompleta = path.join(rutaDirectorio, archivo);
        try {
          const resultado = await this.procesarArchivoTexto(rutaCompleta);
          resultados.push(resultado);
        } catch (error) {
          console.error(`❌ Error procesando ${archivo}:`, error.message);
        }
      }

      return resultados;
    } catch (error) {
      console.error("❌ Error procesando directorio:", error.message);
      throw error;
    }
  }

  // Generar reporte consolidado
  async generarReporte(resultados) {
    const reporte = {
      fechaGeneracion: new Date().toISOString(),
      totalArchivos: resultados.length,
      estadisticasGlobales: {
        totalPalabras: resultados.reduce((sum, r) => sum + r.palabras, 0),
        totalCaracteres: resultados.reduce((sum, r) => sum + r.caracteres, 0),
        promedioPalabras: Math.round(
          resultados.reduce((sum, r) => sum + r.palabras, 0) / resultados.length
        ),
        archivosProcesados: resultados.length,
      },
      detalleArchivos: resultados,
    };

    const rutaReporte = path.join(
      this.directorioBase,
      "reporte-procesamiento.json"
    );
    await fs.writeFile(rutaReporte, JSON.stringify(reporte, null, 2));

    console.log("📊 Reporte generado:", rutaReporte);
    return reporte;
  }

  async backUpAutomatico() {
    const timestamp = new Date().toISOString();

    try {
      const directorioBackUp = path.join(
        this.directorioBase,
        "backups",
        "backup",
        `logBackup-${timestamp}`
      );
      await fs.mkdir(directorioBackUp, { recursive: true });

      // leer archivos actuales
      const archivos = await fs.readdir(this.directorioBase, {
        recursive: true,
      });

      const resultadosBackup = {
        exitosos: [],
        fallidos: [],
      };

      for (const archivo of archivos) {
        const origen = path.join(this.directorioBase, archivo);
        const destino = path.join(directorioBackUp, archivo);

        // evita loop creando backups de carpeta backups
        if (archivo.startsWith("backups")) {
          continue;
        }

        try {
          const stats = await fs.stat(origen);
          // crea el directorio
          if (stats.isDirectory()) {
            await fs.mkdir(destino, { recursive: true });

            // copia si es archivo de manera recursiva
          } else if (stats.isFile()) {
            const directorioDestino = path.dirname(destino);
            await fs.mkdir(directorioDestino, { recursive: true });

            await this.copiarArchivoStreams(origen, destino);
            resultadosBackup.exitosos.push(archivo);
          }
        } catch (error) {
          console.error(` Error copiando ${archivo}:`, error.message);
          resultadosBackup.fallidos.push({ archivo, error: error.message });
        }
      }

      // log
      const logBackup = {
        fecha: new Date().toISOString(),
        directorioOrigen: this.directorioBase,
        directorioBackUp: directorioBackUp,
        totalArchivos: archivos.length,
        exitosos: resultadosBackup.exitosos.length,
        fallidos: resultadosBackup.fallidos.length,
      };

      const rutaReporteLog = path.join(
        directorioBackUp,
        "reporte-procesamiento.json"
      );
      await fs.writeFile(rutaReporteLog, JSON.stringify(logBackup, null, 2));

      console.log(" BACKUP COMPLETADO:");
      console.log(`Total archivos: ${logBackup.totalArchivos}`);
      console.log(`Exitosos: ${logBackup.exitosos}`);
      console.log(`Fallidos: ${logBackup.fallidos}`);
      console.log(`Ubicación: ${directorioBackUp}`);
    } catch (error) {
      console.error("Error en backup automático:", error.message);
      throw error;
    }
  }

  // en minutos
  ejecucionBackUpAutomatico(intervalo = 1) {
    console.log("Iniciando Back Up automático");
    this.backUpAutomatico();

    setInterval(async () => {
      await this.backUpAutomatico();
    }, intervalo * 60 * 1000);
  }

  async buscarPorPalabra(palabra) {
    const archivos = await fs.readdir(this.directorioBase);

    const resultados = [];

    for (const archivo of archivos) {
      if (archivo.endsWith(".txt") || archivo.endsWith(".md")) {
        const texto = await fs.readFile(
          path.join(this.directorioBase, archivo),
          "utf8"
        );

        if (texto.includes(palabra)) {
          resultados.push(archivo);
        }
      }
    }
    console.log(
      `Archivos encontrados conteniendo ${palabra}: ${resultados.join(", ")}`
    );

    return resultados;
  }
}

// Demostración del sistema completo
async function demostrarSistemaArchivos() {
  console.log("🚀 DEMOSTRACIÓN: SISTEMA DE PROCESAMIENTO DE ARCHIVOS\n");

  const procesador = new ProcesadorArchivos("./demo-archivos");

  // 1. Inicializar estructura
  console.log("🏗️ Inicializando estructura...");
  await procesador.inicializar();

  // 2. Crear archivos de ejemplo
  console.log("\n📝 Creando archivos de ejemplo...");
  const archivosEjemplo = [
    {
      nombre: "documento1.txt",
      contenido:
        "Este es un documento de ejemplo con varias palabras para procesar.",
    },
    {
      nombre: "documento2.txt",
      contenido:
        "Otro documento más largo con más contenido y más palabras para el análisis.",
    },
    {
      nombre: "notas.md",
      contenido:
        "# Notas Importantes\n\n- Aprender Node.js\n- Practicar streams\n- Dominar el sistema de archivos",
    },
  ];

  for (const archivo of archivosEjemplo) {
    const ruta = path.join("./demo-archivos", archivo.nombre);
    await fs.writeFile(ruta, archivo.contenido);
    console.log(`✅ Creado: ${archivo.nombre}`);
  }

  // 3. Procesar archivos
  console.log("\n⚙️ Procesando archivos...");
  const resultados = await procesador.procesarDirectorio("./demo-archivos");

  // 4. Convertir archivo a mayúsculas
  console.log("\n🔄 Convirtiendo archivo a mayúsculas...");
  await procesador.convertirAMayusculas(
    "./demo-archivos/documento1.txt",
    "./demo-archivos/documento1-mayusculas.txt"
  );

  // 5. Copiar archivo usando streams
  console.log("\n📋 Copiando archivo con streams...");
  await procesador.copiarArchivoStreams(
    "./demo-archivos/notas.md",
    "./demo-archivos/copia-notas.md"
  );

  // 6. Generar reporte
  console.log("\n📊 Generando reporte...");
  const reporte = await procesador.generarReporte(resultados);

  console.log("\n📈 ESTADÍSTICAS FINALES:");
  console.log(
    `- Archivos procesados: ${reporte.estadisticasGlobales.archivosProcesados}`
  );
  console.log(
    `- Total palabras: ${reporte.estadisticasGlobales.totalPalabras}`
  );
  console.log(
    `- Promedio palabras: ${reporte.estadisticasGlobales.promedioPalabras}`
  );

  // Backup
  await procesador.backUpAutomatico();

  // Busqueda por palabra

  await procesador.buscarPorPalabra("documento");

  console.log("\n🎯 Sistema de archivos completado exitosamente!");
}

// Ejecutar demostración
demostrarSistemaArchivos().catch((error) => {
  console.error("❌ Error en la demostración:", error.message);
});
