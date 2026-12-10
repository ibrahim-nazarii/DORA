-- =============================================================================
-- 00_settings_docker.hql - Réglages de session propres au conteneur Docker
-- -----------------------------------------------------------------------------
-- Passé à beeline avec l'option -i (fichier d'initialisation), UNIQUEMENT en
-- Docker (variable HIVE_INIT de conf/docker.env). Sur le cluster, on ne force
-- rien : la file YARN "students" est partagée et dimensionnée par l'admin.
--
-- Pas de "USE <base>" ici : ce fichier est exécuté avant 01_database.hql,
-- c'est-à-dire avant que la base existe.
--
-- Pourquoi : dans Docker, Hive 4 s'exécute en MapReduce sur un YARN de 2 Go.
-- Chaque job paie 15 à 20 s de démarrage de conteneurs. Le mode local exécute
-- les petits jobs dans une JVM locale, sans conteneur YARN.
-- =============================================================================

-- Active le mode local automatique pour les petites requêtes.
SET hive.exec.mode.local.auto=true;

-- Au-delà de 64 Mo lus, la requête part sur YARN.
-- Une partition brute = 3,3 Mo (mode local) ; les 90 partitions brutes = 293 Mo (YARN).
-- Seuil prudent : la JVM locale n'a que 512 Mo (HADOOP_HEAPSIZE=512 dans l'image).
SET hive.exec.mode.local.auto.inputbytes.max=67108864;

-- Nombre maximal de fichiers lus en mode local (4 par défaut). Les tables
-- d'indicateurs ont un petit fichier par jour (90 fichiers) : sans ce réglage,
-- elles ne profiteraient jamais du mode local.
SET hive.exec.mode.local.auto.input.files.max=100;
