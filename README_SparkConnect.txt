================================================================================
 SPARK CONNECT SOBRE KUBEFLOW SPARK OPERATOR - DISEÑO Y DOCUMENTACION
================================================================================

Este documento describe cómo se integra Spark Connect a este repo, usando el
CRD `SparkConnect` del Kubeflow Spark Operator (ya vendorizado, ver
k8s/spark-operator-crds.yaml). Es un flujo NUEVO y adicional: no modifica ni
reemplaza los flujos ya existentes (submit-job.sh, submit-job-operator.sh,
jobs/spark-job-*.yaml, jobs/operator/spark-app-*.yaml quedan intactos).


--------------------------------------------------------------------------------
1. CONTEXTO / POR QUE
--------------------------------------------------------------------------------

El Kubeflow Spark Operator ya instalado en este repo (scripts/setup-operator.sh)
resuelve dos formas de envío de jobs EFIMEROS (batch):
  - submit-job.sh              -> Job nativo (spark-submit directo)
  - submit-job-operator.sh     -> SparkApplication (CRD del operador)

Spark Connect es distinto: necesita un SERVIDOR gRPC PERSISTENTE al que
múltiples clientes se conectan remotamente vía `sc://host:15002`, no un Job
que corre y termina.

Investigando el operador ya vendorizado en este repo (chart v2.5.2) se
confirmó que trae un TERCER CRD, pensado justo para esto:

    sparkconnects.sparkoperator.k8s.io   (kind: SparkConnect)

scripts/setup-operator.sh ya lo instala junto a SparkApplication y
ScheduledSparkApplication (ver el comentario en ese script), pero nunca se
había usado hasta ahora. Con este CRD el controlador del operador administra
el servidor Connect de larga duración y su Service de forma declarativa - no
hace falta simular esto a mano con un SparkApplication + mainClass =
org.apache.spark.sql.connect.service.SparkConnectServer.

Schema real de SparkConnectSpec (extraído del openAPIV3Schema vendorizado,
k8s/spark-operator-crds.yaml, ~línea 24905 en adelante):
    image, sparkVersion, sparkConf, hadoopConf,
    server (cores/memory/service/template),
    executor (cores/memory/instances/template),
    dynamicAllocation

Notar que NO tiene mainClass / mainApplicationFile / restartPolicy: el
controlador ya sabe arrancar el Connect server internamente y lo mantiene
vivo por su cuenta (no es semántica de Job). El campo server.service embebe
un v1.Service COMPLETO -> el propio CRD crea el Service que expone los
puertos, no hace falta un manifiesto de Service aparte.

Verificación de imagen base:
    docker run --rm apache/spark:3.5.3-python3 ls /opt/spark/jars
La imagen spark-jobs:latest NO trae los jars de Spark Connect (0 de 252 jars
coinciden con "connect"). Sin ellos el servidor no arranca. La solución
estándar de Spark (start-connect-server.sh --packages
org.apache.spark:spark-connect_2.12:<ver>) resuelve esto vía Maven en tiempo
de ejecución - se adopta el mismo mecanismo vía
spec.sparkConf["spark.jars.packages"]. Esto requiere que el pod tenga salida
a internet (Maven Central) la primera vez que arranca. Es una limitación
conocida, aceptable para este repo de desarrollo local; si en la práctica
resulta poco confiable, la alternativa (hornear los jars en la imagen en
build-time) queda como mejora futura.

DECISIONES EXPLICITAS DEL USUARIO:
  - Los YAML SparkApplication ya existentes (jobs/operator/spark-app-*.yaml)
    y los Job nativos sueltos (jobs/spark-job-*.yaml) NO se tocan. Spark
    Connect se agrega en paralelo, con manifiestos y scripts propios.
  - Se quiere acceso a la UI de Spark Connect (la pestaña "Connect" dentro
    de la Spark UI normal del driver, puerto 4040 por defecto - no es un
    servicio separado, es la misma Spark UI de siempre con detalle de
    sesiones/requests de Connect) JUNTO CON - no en lugar de - el Spark
    History Server ya desplegado. Se complementan: la UI en vivo (4040)
    muestra el estado actual mientras el server corre; el History Server
    sigue mostrando la app como "incomplete application" (Spark refresca
    periódicamente los logs .inprogress) y el detalle final cuando se pare.


--------------------------------------------------------------------------------
2. ARCHIVOS NUEVOS
--------------------------------------------------------------------------------

--- jobs/operator/spark-connect-server.yaml ---------------------------------

Manifiesto kind: SparkConnect (namespace spark), mismo estilo que
jobs/operator/spark-app-*.yaml:

    apiVersion: sparkoperator.k8s.io/v1alpha1
    kind: SparkConnect
    metadata:
      name: spark-connect
      namespace: spark
    spec:
      sparkVersion: "3.5.3"
      image: spark-jobs:latest
      sparkConf:
        spark.jars.packages: "org.apache.spark:spark-connect_2.12:3.5.3"
        spark.eventLog.enabled: "true"
        spark.eventLog.dir: "/tmp/spark-events"
      server:
        cores: 1
        memory: "512m"
        service:
          metadata:
            name: spark-connect
          spec:
            type: NodePort
            ports:
              - port: 15002
                targetPort: 15002
                nodePort: 30150
                name: spark-connect
              - port: 4040
                targetPort: 4040
                nodePort: 30151
                name: spark-ui
        template:
          spec:
            serviceAccountName: spark
            volumes:
              - name: spark-events
                persistentVolumeClaim:
                  claimName: spark-history-pvc
            containers:
              - name: spark-kubernetes-driver
                volumeMounts:
                  - name: spark-events
                    mountPath: /tmp/spark-events
      executor:
        cores: 1
        memory: "512m"
        instances: 2

Notas de diseño:
  - nodePort 30150 (gRPC Connect) y 30151 (Spark UI, puerto interno 4040)
    siguen la convención de puertos fijos ya usada en el repo (30050
    dashboard, 30080 history server - ver CLAUDE.md). El MISMO Service
    expone ambos puertos, no hace falta un segundo Service.
  - server.template usa el nombre de contenedor "spark-kubernetes-driver":
    es el nombre por defecto que Spark espera para fusionar pod templates
    (spark.kubernetes.driver.podTemplateContainerName), así el volumeMount
    se aplica sin config adicional.
  - Se reutiliza el PVC spark-history-pvc y el ServiceAccount spark ya
    existentes - ninguna RBAC nueva hace falta (el Role de spark ya cubre
    pods/services/configmaps/pvc).
  - executor.instances: 2 estático (no dynamicAllocation) por simplicidad y
    consistencia con el resto de los jobs del repo; evita depender de un
    external shuffle service que no existe en este cluster.

--- scripts/setup-connect-server.sh ------------------------------------------

Script nuevo, mismo estilo (print_step/print_success, set -e) que
setup-operator.sh / submit-job-operator.sh:

  1. Valida prerequisitos:
       - CRD sparkconnects.sparkoperator.k8s.io instalado (si no, indica
         correr ./scripts/setup-operator.sh)
       - PVC spark-history-pvc existe (si no, indica ./scripts/setup-ui.sh)
     (mismo patrón fail-fast que submit-job-operator.sh)
  2. Reconstruye/carga spark-jobs:latest igual que los otros scripts.
  3. kubectl delete sparkconnect spark-connect -n spark --ignore-not-found
     kubectl apply -f jobs/operator/spark-connect-server.yaml
  4. Espera a que el pod del server esté Running (mismo patrón de polling
     por label que submit-job-operator.sh; confirmar el label real del pod
     creado por este CRD durante la primera corrida real, no está fijado en
     el schema del CRD).
  5. Al final imprime, para el cliente Connect y para la UI, ambas formas de
     acceder (mismo patrón dual que setup-ui.sh ya usa para
     dashboard/history-server):
       - Directo: sc://$(minikube ip):30150   (cliente)
                  http://$(minikube ip):30151 (UI)
       - Port-forward (más confiable en OrbStack/WSL, igual que ya
         documenta setup-ui.sh):
           kubectl port-forward -n spark svc/spark-connect 15002:15002 4040:4040
           -> cliente en sc://localhost:15002, UI en http://localhost:4040

  No se crea un script de teardown separado: se documenta directamente
    kubectl delete sparkconnect spark-connect -n spark
  (evita una abstracción de más para un one-liner).

--- connect_client_example.py -------------------------------------------------

Vive en la raíz del repo, NO dentro de jobs/ - no corre dentro del cluster ni
se hornea en la imagen, es un cliente que corre en la máquina del usuario
contra el servidor remoto:

    from pyspark.sql import SparkSession

    spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
    df = spark.createDataFrame([("hello", 1), ("world", 2)], ["word", "count"])
    df.show()
    spark.stop()

Sirve como verificación end-to-end rápida. Requiere pip install
pyspark==3.5.3 en la máquina local (misma versión que el cluster, ver
Dockerfile línea 6).


--------------------------------------------------------------------------------
3. ARCHIVOS EXISTENTES CON CAMBIOS MENORES
--------------------------------------------------------------------------------

--- scripts/cleanup.sh ---
Añade la limpieza del recurso SparkConnect junto a la ya existente de
sparkapplications, antes del borrado masivo de pods:

    kubectl delete sparkconnects --all -n spark 2>/dev/null || true

--- CLAUDE.md ---
Añade un párrafo corto en la sección "Spark Operator path" documentando este
tercer flujo: CRD SparkConnect (ya vendorizado junto a
SparkApplication/ScheduledSparkApplication, sin tocar los manifiestos
existentes), naturaleza persistente (no Job / no restartPolicy, el
controlador la mantiene viva), el Service NodePort que crea el propio CRD
exponiendo tanto el puerto gRPC (30150) como la Spark UI (30151->4040, con
la pestaña "Connect"), que el History Server sigue funcionando en paralelo
(misma PVC / event log dir compartidos), y la dependencia de red saliente
para resolver spark.jars.packages en el primer arranque.

--- README.md ---
Nueva subsección dentro de "Alternative: Spark Operator (experimental)" con
los comandos (./scripts/setup-connect-server.sh, cómo conectar un cliente,
cómo abrir la UI de Connect, cómo verlo: kubectl get sparkconnect -n spark),
mismo estilo breve que la subsección de SparkApplication ya existente ahí.


--------------------------------------------------------------------------------
4. FUERA DE ALCANCE
--------------------------------------------------------------------------------

  - Los manifiestos existentes (jobs/operator/spark-app-*.yaml,
    jobs/spark-job-*.yaml) y sus scripts (submit-job.sh,
    submit-job-operator.sh) no se modifican.
  - No se hornean los jars de Spark Connect en la imagen Docker (mejora
    futura si --packages resulta poco confiable en la práctica).
  - No se toca el dashboard (dashboard/app.py).
  - No se implementa dynamicAllocation para los executors.


--------------------------------------------------------------------------------
5. VERIFICACION (paso a paso)
--------------------------------------------------------------------------------

  1. kubectl get crd sparkconnects.sparkoperator.k8s.io
     -> confirmar que ya está instalado (debería estarlo si
        setup-operator.sh ya corrió antes).

  2. ./scripts/setup-connect-server.sh
     -> confirmar kubectl get sparkconnect spark-connect -n spark
     -> confirmar que aparece un pod server en Running
        (kubectl get pods -n spark -l ..., confirmar el label real del pod
        en este paso)

  3. kubectl get svc spark-connect -n spark
     -> confirmar los NodePorts 30150 (gRPC) y 30151 (UI) asignados.

  4. Port-forward:
        kubectl port-forward -n spark svc/spark-connect 15002:15002 4040:4040
     Correr localmente:
        python connect_client_example.py
     -> debe imprimir el DataFrame de prueba sin error.

  5. Con el cliente conectado, abrir http://localhost:4040
     -> confirmar que la Spark UI carga y muestra la pestaña "Connect" con
        la sesión/request de prueba.

  6. Confirmar en el Spark History Server (http://localhost:18080) que la
     misma app aparece (como "incomplete application" mientras el server
     sigue vivo) -> valida que el PVC de event logs se comparte
     correctamente también en este flujo, en paralelo a la UI en vivo.

  7. ./scripts/cleanup.sh
     -> confirmar que también borra el SparkConnect (no solo pods sueltos
        que el controlador recrearía).


--------------------------------------------------------------------------------
6. RESULTADOS REALES DE LA VALIDACION (post-implementación)
--------------------------------------------------------------------------------

Todo lo de arriba se probó de punta a punta contra un cluster minikube real.
Quedó funcionando, pero se encontraron y arreglaron 3 bugs reales en el
manifiesto (ninguno relacionado con red/Maven Central como se pensaba
originalmente - los tres son de permisos de la imagen base, expuestos porque
SparkConnect es el primer flujo del repo que usa spark.jars.packages):

  1. imagePullPolicy: Always por default en tags ":latest" -> el pod
     intentaba bajar spark-jobs:latest de un registro que no existe
     (ImagePullBackOff). SparkConnectSpec no tiene un campo top-level
     imagePullPolicy como SparkApplication - hay que setearlo a mano en
     server.template / executor.template. Ya corregido en el yaml.

  2. $HOME (/home/spark) no existe en la imagen base y el usuario no-root
     "spark" no puede crearlo -> Ivy no puede cachear ahí
     (FileNotFoundException al resolver spark.jars.packages). Arreglado con
     spark.jars.ivy: "/tmp/ivy2" en sparkConf.

  3. El WORKDIR de la imagen (/opt/spark/jobs) es de root, modo 755 -> al
     usar spark.jars.packages, Spark intenta copiar un jar "sentinela"
     (org.spark-project.spark_unused) al directorio de trabajo del proceso,
     y falla con AccessDeniedException para el usuario no-root. Esto rompía
     SOLO a los executors (no al driver directamente), con un síntoma
     engañoso en el driver ("Lost executor ... Unable to create executor
     due to ./org.spark-project.spark_unused-1.0.0.jar", reintentos en
     cascada, "Max number of executor failures reached"). El stack trace
     real solo aparece en el log del propio pod executor, que además se
     reemplaza en <1s cuando falla - hubo que usar
     `kubectl get events -n spark` para encontrar los nombres, y una carrera
     con `kubectl logs` en background contra un `kubectl get pods -w` para
     capturarlos. Arreglado con workingDir: /tmp en ambos contenedores.

Confirmado contra un deploy real: el pod del server SIEMPRE se llama
"spark-connect-server" (label spark-role=connect-server - no
spark-role=driver como SparkApplication), y los executors se llaman
"spark-connect-exec-<n>" (label spark-role=executor, igual que siempre).
scripts/setup-connect-server.sh ya usa estos nombres/labels reales, no una
suposición.

Cliente: el paquete correcto es "pyspark[connect]==3.5.3", NO "pyspark" a
secas - sin el extra [connect] faltan grpcio/pandas/pyarrow y falla con
ImportError apenas se intenta conectar.

Cliente y server están completamente desacoplados (hablan gRPC): la salida
de df.show()/print() se renderiza SIEMPRE del lado del cliente (en la
terminal donde corrés connect_client_example.py), nunca en los logs del pod
spark-connect-server. `kubectl logs spark-connect-server` solo muestra la
maquinaria interna de ejecución (DAGScheduler, el mantenimiento periódico de
SparkConnectExecutionManager, etc.) - eso es lo esperado, no un signo de que
algo esté roto.

Además se agregó .dockerignore en la raíz del repo (excluye .venv/, .git/,
etc.) - sin él, cada `docker build` tardaba 5+ minutos subiendo un .venv de
664MB como build context; con él, ~10 segundos. Beneficia a todos los
scripts que hacen docker build, no solo a este flujo.

================================================================================
