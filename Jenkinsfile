// Job cnesdata-build/build (develop): one release per git tree, pushed to GHCR.
// Steps live in deploy/ci/build.sh; runbook: docs/runbooks/release.md.
// Heavy stages hold the global vps-ci-slot lock; every shell step starts with an empty HOME.
// Tool caches live beside the job workspace unless the agent defines them; the Go modcache is
// read-only, hence the chmod before the HOME is recreated.
def homeScript(String script) {
  return '''export HOME="${WORKSPACE_TMP:?}/home"
: "${GOMODCACHE:=${WORKSPACE_TMP%/*}/go-mod}" "${GOCACHE:=${WORKSPACE_TMP%/*}/go-build}"
: "${GOLANGCI_LINT_CACHE:=${WORKSPACE_TMP%/*}/golangci-lint}"
: "${UV_CACHE_DIR:=${WORKSPACE_TMP%/*}/uv}" "${TRIVY_CACHE_DIR:=${WORKSPACE_TMP%/*}/trivy}"
export GOMODCACHE GOCACHE GOLANGCI_LINT_CACHE UV_CACHE_DIR TRIVY_CACHE_DIR
chmod -R u+w "$HOME" 2>/dev/null || true
rm -rf "$HOME"
mkdir -p "$HOME"
''' + script
}

def runSh(String script) {
  sh(script: homeScript(script))
}

def runShOut(String script) {
  return sh(returnStdout: true, script: homeScript(script)).trim()
}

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
          env.TREE = runShOut("git rev-parse 'HEAD^{tree}'")
          env.COMMIT = runShOut('git rev-parse HEAD')
        }
        withCredentials([usernamePassword(credentialsId: 'ghcr-push',
            usernameVariable: 'GHCR_USER', passwordVariable: 'GHCR_TOKEN')]) {
          script { runSh('deploy/ci/build.sh login') }
        }
        script {
          env.RELEASE_STATE = runShOut('deploy/ci/build.sh state')
          echo "release_state=${env.RELEASE_STATE} tree=${env.TREE} commit=${env.COMMIT}"
        }
      }
    }
    stage('Images') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        lock('vps-ci-slot') {
          script {
            runSh('deploy/ci/build.sh image central_api production')
            runSh('deploy/ci/build.sh image data_processor')
          }
        }
      }
    }
    stage('Dashboard dist') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        lock('vps-ci-slot') {
          script { runSh('deploy/ci/build.sh dist') }
        }
      }
    }
    stage('Scan') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        lock('vps-ci-slot') {
          script {
            // One step, so the Trivy DB in the empty HOME is downloaded once per build.
            runSh('''deploy/ci/build.sh scan "$(cat out/central_api.ref)"
deploy/ci/build.sh scan "$(cat out/data_processor.ref)"''')
          }
        }
      }
    }
    stage('Release') {
      when { environment name: 'RELEASE_STATE', value: 'absent' }
      steps {
        script { runSh('deploy/ci/build.sh release') }
        archiveArtifacts artifacts: 'out/release/*, out/*.ref', fingerprint: true
      }
    }
  }
  post {
    always {
      script { runSh('rm -rf "$DOCKER_CONFIG"') }
    }
  }
}
