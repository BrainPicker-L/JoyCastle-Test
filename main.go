package main

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
)

// 配置常量
const (
	// TotalBits 总位数限制 float64  2^53
	TotalBits = 53

	// TimeBits 时间占用的位数：22位, 约等于48.5 天
	TimeBits = 22

	// ScoreBits 分数占用的位数：53 - 22 = 31位, 21 亿
	ScoreBits = TotalBits - TimeBits

	// TimeMask 时间掩码
	TimeMask = (1 << TimeBits) - 1
)

/*
要求：
1. 分数从高到低进行排序。
2. 如果多位玩家分数相同 ，则先得到该分数的玩家排在前面
	a. 设计的redis的key要求score+时间倒序
*/

// GenRankScore 生成 Redis ZSet 使用的 Score
// userScore: 用户分数
// activeStartTime: 活动开始时间的
// eventTime: 用户达成该分数的
func (s *Rank) GenRankScore(userScore int64, eventTime int64) (float64, error) {
	// 1. 安全检查：分数不能超过 31 位
	maxScore := int64(1<<ScoreBits) - 1
	if userScore > maxScore {
		// 实际业务中可能需要截断或报错
		return 0, fmt.Errorf(" Score %d exceeds limit,", userScore)
	}

	// 2. 计算相对时间 (活动开始了多少秒)
	deltaSeconds := eventTime - s.activeStartTime

	// 3. 用户达成该分数时间早于活动开始时间，达成该积分的时间>48天，则报错
	if deltaSeconds < 0 || deltaSeconds > TimeMask {
		return 0, fmt.Errorf(" DeltaSeconds %d exceeds limit,", deltaSeconds)
	}

	// 4. 计算时间部分的“反转值”
	invertedTime := int64(TimeMask) - deltaSeconds

	// 5. 组合 Score 结构: [ 分数 (31位) ] [ 时间 (22位) ]
	combined := (userScore << TimeBits) | invertedTime

	// 6. 转为 float64 返回给 Redis
	return float64(combined), nil
}

// DecodeRankScore  从 Redis Score 还原出 分数 和 耗时
func (s *Rank) DecodeRankScore(redisScore float64) (int64, int64) {
	combined := int64(redisScore)

	// 还原时间部分 (取低 22 位)
	invertedTime := combined & TimeMask
	deltaSeconds := int64(TimeMask) - invertedTime
	eventTime := s.activeStartTime + deltaSeconds

	// 还原分数部分 (右移 22 位)
	score := combined >> TimeBits

	return score, eventTime
}

type Rank struct {
	// 排行榜名字
	key string
	// activeStartTime: 活动开始时间的
	activeStartTime int64
	rdb             *redis.Client
}

// UpdatePlayerScore 更新玩家积分
// userScore: 用户分数
// eventTime: 用户达成该分数的
func (s *Rank) UpdatePlayerScore(ctx context.Context, playerID string, userScore int64, eventTime int64) error {
	score, err := s.GenRankScore(userScore, eventTime)
	if err != nil {
		return err
	}

	return s.rdb.ZAdd(ctx, s.key, redis.Z{
		Score:  score,
		Member: playerID,
	}).Err()
}

type RankInfo struct {
	PlayerID string
	Score    int64 // 这是一个整数展示给前端
	Rank     int64
}

// QueryPlayerRank 查询玩家当前排名。分数从高到低进行排序
func (s *Rank) QueryPlayerRank(ctx context.Context, playerID string) (*RankInfo, error) {
	// 获取排名
	rank, err := s.rdb.ZRevRank(ctx, s.key, playerID).Result()
	if err != nil {
		if err == redis.Nil {
			return &RankInfo{PlayerID: playerID, Rank: -1, Score: 0}, err
		}
		return nil, err
	}

	// 获取分数
	scoreRdb := float64(s.rdb.ZScore(ctx, s.key, playerID).Val())
	score, _ := s.DecodeRankScore(scoreRdb)
	return &RankInfo{PlayerID: playerID, Score: score, Rank: rank}, nil

}

// ListRangeN 获取前 N 名玩家的分数和名次。分数从高到低进行排序
func (s *Rank) ListRangeN(ctx context.Context, n int64) ([]*RankInfo, error) {
	res, err := s.rdb.ZRevRangeWithScores(ctx, s.key, 0, n-1).Result()
	if err != nil {
		return nil, err
	}
	list := make([]*RankInfo, len(res))
	for i, z := range res {
		score, _ := s.DecodeRankScore(z.Score)
		list = append(list, &RankInfo{
			PlayerID: z.Member.(string),
			Score:    score,
			Rank:     int64(i + 1),
		})
	}
	return list, nil
}

// ListPlayerRangerN 查询自己名次前后共 N 名玩家的分数和名次。分数从高到低进行排序
func (s *Rank) ListPlayerRangerN(ctx context.Context, playerID string, rangeVal int) ([]*RankInfo, error) {
	rank, err := s.rdb.ZRevRank(ctx, s.key, playerID).Result()
	if err != nil {
		return nil, err
	}
	half := int64(rangeVal / 2)
	start := rank - half
	stop := rank + half
	if start < 0 {
		start = 0
	}
	res, err := s.rdb.ZRevRangeWithScores(ctx, s.key, start, stop).Result()
	if err != nil {
		return nil, err
	}
	list := make([]*RankInfo, len(res))
	for i, z := range res {
		score, _ := s.DecodeRankScore(z.Score)
		list = append(list, &RankInfo{
			PlayerID: z.Member.(string),
			Score:    score,
			Rank:     int64(i + 1),
		})
	}
	return list, nil
}
