// Job cnesdata-build/build (develop): one release per git tree, pushed to GHCR.
// Steps live in deploy/ci/build.sh; runbook: docs/runbooks/release.md.
pipeline {
  agent { label 'linux-build' }
  options {
    disableConcurrentBuilds()
    buildDiscarder(logRotator(numToKeepStr: '30'))
    timestamps()
    timeout(time: 120, unit: 'MINUTES')
  }
  environment {
    OUT = 'out'
    DOCKER_CONFIG = "${WORKSPACE}@tmp/docker-config"
  }
  stages {
    stage('Resolve') {
      steps {
        script {
          env.TREE = sh(returnStdout: true, script: "git rev-parse 'HEAD^{tree}'").trim()
          env.COMMIT = sh(returnStdout: true, script: 'git rev-parse HEAD').trim()
        }
        withCredentials([usernamePassword(credentialsId: 'ghcr-push',
            usernameVariable: 'GHCR_USER', passwordVariable: 'GHCR_TOKEN')]) {
          sh 'deploy/ci/build.sh login'
        }
        script {
          env.RELEASE_STATE = sh(returnStdout: true, script: 'deploy/ci/build.sh state').trim()
          echo "release_state=${env.RELEASE_STATE} tree=${env.TREE} commit=${env.COMMIT}"
        }
      }
    }
    stage('Images') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        sh 'deploy/ci/build.sh image central_api production'
        sh 'deploy/ci/build.sh image data_processor'
      }
    }
    stage('Dashboard dist') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        sh 'deploy/ci/build.sh dist'
      }
    }
    stage('Scan') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        sh 'deploy/ci/build.sh scan "$(cat out/central_api.ref)"'
        sh 'deploy/ci/build.sh scan "$(cat out/data_processor.ref)"'
      }
    }
    stage('Release') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        sh 'deploy/ci/build.sh release'
        archiveArtifacts artifacts: 'out/release/*, out/*.ref', fingerprint: true
      }
    }
  }
  post {
    always {
      sh 'rm -rf "$DOCKER_CONFIG"'
    }
  }
}
