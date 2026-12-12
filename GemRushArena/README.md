# GemRushArena

- **작성자:** 정현호 (학번: 22220821)
- **GitHub 저장소:** https://github.com/hyunho4/HYUN.git

## 1. 게임 소개
실시간 멀티플레이어 콘솔 배틀아레나 게임입니다. 플레이어는 아레나에서 이동하며 코인(`c`, +1점)과 젬(`g`, +5점)을 획득하고 폭탄(`b`, -3점/스턴)을 피하며 제한 시간 동안 점수를 경쟁합니다. 채팅과 `/rank` 랭킹 조회 기능을 지원합니다.

## 2. 강의 배운 내용 반영
1. **TCP 서버 & 비동기 다중 접속:** 접속 처리, 채팅, `/rank` 랭킹 요청, 라운드 종료 알림 전달
2. **UDP 위치·상태 동기화:** 실시간 이동 및 상태 브로드캐스트
3. **서버 권위 판정 & 틱 루프:** 이동 검증, 아이템/충돌 판정, 점수/스턴 및 라운드 타이머 관리
4. **MySQL 연동 및 저장 처리:** `gemrush_game` 데이터베이스 및 `matches`, `players`, `match_results` 테이블 연계 (연결 불가 시 로컬 JSON 로그 모드 동작)
5. **로컬/추가 저장소 연계:** Redis/MongoDB 연계 구조 및 미연결 시 안전 폴백 처리

## 3. DB 설정 및 테이블 생성 방법
MySQL 접속 주소는 `localhost:3306` 기준을 사용합니다.

1. MySQL(`localhost:3306`)에 접속합니다.
2. 아래 SQL을 실행해 `gemrush_game` 데이터베이스와 테이블을 생성합니다.

```sql
CREATE DATABASE IF NOT EXISTS gemrush_game CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
USE gemrush_game;

CREATE TABLE IF NOT EXISTS matches (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    match_uuid VARCHAR(32) NOT NULL,
    ended_at DATETIME NOT NULL
);

CREATE TABLE IF NOT EXISTS players (
    nickname VARCHAR(50) PRIMARY KEY,
    best_score INT NOT NULL DEFAULT 0,
    total_games INT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS match_results (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    match_id BIGINT NOT NULL,
    nickname VARCHAR(50) NOT NULL,
    score INT NOT NULL,
    player_rank INT NOT NULL,
    FOREIGN KEY (match_id) REFERENCES matches(id) ON DELETE CASCADE
);