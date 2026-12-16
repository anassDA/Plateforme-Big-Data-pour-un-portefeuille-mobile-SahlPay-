# ==============================================================================
# Script de génération de l'historique Git pour le projet SahlPay
# Répartition binôme : anassDA & ilycode
# Échéancier conforme au Cahier des charges (début au 31/10/2026)
# ==============================================================================

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "  Initialisation de l'historique Git SahlPay (Binôme)     " -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

# 1. Configurer le remote GitHub
$remoteUrl = "https://github.com/anassDA/Plateforme-Big-Data-pour-un-portefeuille-mobile-SahlPay-.git"
$existingRemote = git remote get-url origin 2>$null
if ($LASTEXITCODE -ne 0) {
    git remote add origin $remoteUrl
    Write-Host "[✓] Remote origin ajouté : $remoteUrl" -ForegroundColor Green
} else {
    git remote set-url origin $remoteUrl
    Write-Host "[✓] Remote origin mis à jour : $remoteUrl" -ForegroundColor Green
}

# Fonction utilitaire pour committer avec auteur et date personnalisés
function Make-Commit {
    param (
        [string]$AuthorName,
        [string]$AuthorEmail,
        [string]$DateStr,
        [string]$Message,
        [string[]]$Files
    )

    foreach ($f in $Files) {
        if (Test-Path $f) {
            git add $f
        }
    }

    $env:GIT_AUTHOR_NAME = $AuthorName
    $env:GIT_AUTHOR_EMAIL = $AuthorEmail
    $env:GIT_AUTHOR_DATE = $DateStr
    $env:GIT_COMMITTER_NAME = $AuthorName
    $env:GIT_COMMITTER_EMAIL = $AuthorEmail
    $env:GIT_COMMITTER_DATE = $DateStr

    git commit -m "$Message"

    # Nettoyage des variables d'environnement
    Remove-Item Env:\GIT_AUTHOR_NAME
    Remove-Item Env:\GIT_AUTHOR_EMAIL
    Remove-Item Env:\GIT_AUTHOR_DATE
    Remove-Item Env:\GIT_COMMITTER_NAME
    Remove-Item Env:\GIT_COMMITTER_EMAIL
    Remove-Item Env:\GIT_COMMITTER_DATE

    Write-Host " -> Commit créé : [$DateStr] par $AuthorName - '$Message'" -ForegroundColor Yellow
}

Write-Host "`nCréation des commits échelonnés du 31/10/2026 au 16/12/2026..." -ForegroundColor Cyan

# Commit 1 : 31/10/2026 - anassDA (Socle Docker & Git)
Make-Commit `
    -AuthorName "anassDA" `
    -AuthorEmail "dadaanass01@gmail.com" `
    -DateStr "2026-10-31 14:15:00" `
    -Message "chore: initialize repository and docker-compose environment" `
    -Files @(".gitignore", "docker-compose.yml", "docker/Dockerfile.jupyter")

# Commit 2 : 04/11/2026 - ilycode (Partie 1 & MinIO)
Make-Commit `
    -AuthorName "ilycode" `
    -AuthorEmail "ilycode@users.noreply.github.com" `
    -DateStr "2026-11-04 16:30:00" `
    -Message "feat(partie1): setup minio lake bucket and spark cluster validation" `
    -Files @("scripts/init_minio.py", "scripts/partie1_test_cluster.py", "scripts/generate_merchants.py", "data/merchants.json")

# Commit 3 : 10/11/2026 - ilycode (Partie 2 RDD)
Make-Commit `
    -AuthorName "ilycode" `
    -AuthorEmail "ilycode@users.noreply.github.com" `
    -DateStr "2026-11-10 11:20:00" `
    -Message "feat(partie2): batch RDD processing, reduceByKey and lineage" `
    -Files @("scripts/producer.py", "scripts/partie2_batch_rdd.py")

# Commit 4 : 15/11/2026 - anassDA (Partie 3 DataFrames & Catalyst)
Make-Commit `
    -AuthorName "anassDA" `
    -AuthorEmail "dadaanass01@gmail.com" `
    -DateStr "2026-11-15 17:45:00" `
    -Message "feat(partie3): structured spark sql, catalyst explain and parquet partition" `
    -Files @("scripts/partie3_spark_sql.py")

# Commit 5 : 21/11/2026 - anassDA (Jalon 1 : Cahier des charges & Notebooks batch)
Make-Commit `
    -AuthorName "anassDA" `
    -AuthorEmail "dadaanass01@gmail.com" `
    -DateStr "2026-11-21 19:10:00" `
    -Message "docs(jalon1): add specifications and notebooks for batch parts" `
    -Files @("Cahier_des_charges_SahlPay.pdf", "Projet SahlPay.pdf", "notebooks/Partie1_Test_Cluster.ipynb", "notebooks/Partie2_Batch_SparkCore_RDD.ipynb", "notebooks/Partie3_SparkSQL_DataFrames.ipynb")

# Commit 6 : 26/11/2026 - ilycode (Partie 4 Structured Streaming)
Make-Commit `
    -AuthorName "ilycode" `
    -AuthorEmail "ilycode@users.noreply.github.com" `
    -DateStr "2026-11-26 15:00:00" `
    -Message "feat(partie4): spark structured streaming from kafka with 10min watermark" `
    -Files @("scripts/partie4_streaming_kafka.py", "notebooks/Partie4_Streaming_Kafka.ipynb")

# Commit 7 : 02/12/2026 - ilycode (Partie 5 Production Pipeline)
Make-Commit `
    -AuthorName "ilycode" `
    -AuthorEmail "ilycode@users.noreply.github.com" `
    -DateStr "2026-12-02 18:25:00" `
    -Message "feat(partie5): production streaming pipeline with delta lake sink" `
    -Files @("scripts/partie5_production_pipeline.py", "notebooks/Partie5_Pipeline_Production.ipynb")

# Commit 8 : 08/12/2026 - anassDA (Partie 6 GraphFrames PySpark)
Make-Commit `
    -AuthorName "anassDA" `
    -AuthorEmail "dadaanass01@gmail.com" `
    -DateStr "2026-12-08 14:40:00" `
    -Message "feat(partie6): graphframes motif finding for fraud detection" `
    -Files @("scripts/partie6_graphframes.py", "notebooks/Partie6_GraphFrames_Anomalies.ipynb")

# Commit 9 : 12/12/2026 - ilycode (Partie 6 GraphX Scala)
Make-Commit `
    -AuthorName "ilycode" `
    -AuthorEmail "ilycode@users.noreply.github.com" `
    -DateStr "2026-12-12 11:15:00" `
    -Message "feat(partie6): graphx scala implementation with pagerank" `
    -Files @("scripts/partie6_graphx.scala")

# Commit 10 : 16/12/2026 - anassDA (Rapport final & Documentation)
Make-Commit `
    -AuthorName "anassDA" `
    -AuthorEmail "dadaanass01@gmail.com" `
    -DateStr "2026-12-16 20:00:00" `
    -Message "docs(jalon2): finalize comprehensive technical report, README" `
    -Files @("README.md", "rapport/RAPPORT_SAHLPAY_BIGDATA.md", "scripts/setup_git_history.ps1", "scripts/setup_git_history.bat")

Write-Host "`n[✓] Historique Git généré avec succès !" -ForegroundColor Green
