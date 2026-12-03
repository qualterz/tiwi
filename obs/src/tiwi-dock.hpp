#pragma once

#include <QWidget>
#include <QCheckBox>
#include <QElapsedTimer>
#include <QLabel>
#include <QPushButton>
#include <QTimer>

#include <obs-frontend-api.h>
#include "tiwi_obs.h"

#include <array>
#include <cstdint>
#include <string>

class TiwiDock : public QWidget {
    Q_OBJECT

public:
    explicit TiwiDock(QWidget *parent = nullptr);
    ~TiwiDock() override;

    void onFrontendEvent(enum obs_frontend_event event);
    void shutdown();

protected:
    void changeEvent(QEvent *event) override;

private slots:
    void onToggleStream();
    void onCopyLink();
    void onRegenerateToken();
    void onToggleDiscordActivity(bool checked);
    void onPollMetrics();
    void onOutputStopped();

private:
    void loadConfig();
    void saveConfig() const;
    void restartEngine();
    void startStandaloneStream();
    void stopStandaloneStream();
    void releaseOutput();
    void updateUiState();
    void resetStatusBarMetrics();
    void updateStatusBarMinWidths();
    void showFirstRunDialog();
    void showError(const QString &msg);
    void showWarning(const QString &msg);
    void clearWarning();
    void clearError();

    std::string token_;
    std::string viewerUrl_;
    std::string mqttUrl_;
    std::string stunServer_;
    std::string discordAppId_;
    bool setupCompleted_ = false;
    bool discordActivity_ = false;
    bool discordActivityWarned_ = false;

    TiwiEngine *engine_ = nullptr;
    obs_output_t *output_ = nullptr;
    obs_service_t *service_ = nullptr;
    obs_encoder_t *videoEncoder_ = nullptr;
    obs_encoder_t *audioEncoder_ = nullptr;
    bool streaming_ = false;
    bool stopping_ = false;
    bool showingWarning_ = false;
    uint32_t startSkippedFrames_ = 0;
    uint32_t startTotalFrames_ = 0;
    std::array<double, 5> recentLoss_ = {};
    size_t recentLossCount_ = 0;
    size_t recentLossIdx_ = 0;
    double sessionLossSum_ = 0.0;
    uint64_t sessionLossSamples_ = 0;
    QElapsedTimer streamTimer_;

    QLabel *liveIconLabel_ = nullptr;
    QLabel *uptimeLabel_ = nullptr;
    QLabel *viewersIconLabel_ = nullptr;
    QLabel *viewersLabel_ = nullptr;
    QLabel *outIconLabel_ = nullptr;
    QLabel *outLabel_ = nullptr;
    QLabel *rttLabel_ = nullptr;
    QLabel *errorLabel_ = nullptr;
    QPushButton *regenBtn_ = nullptr;
    QPushButton *toggleBtn_ = nullptr;
    QPushButton *copyLinkBtn_ = nullptr;
    QCheckBox *discordCheck_ = nullptr;
    QTimer *pollTimer_ = nullptr;
};
