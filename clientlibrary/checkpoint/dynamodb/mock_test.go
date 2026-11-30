/*
 * Copyright (c) 2021 VMware, Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of this software and
 * associated documentation files (the "Software"), to deal in the Software without restriction, including
 * without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is furnished to do
 * so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all copies or substantial
 * portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT
 * NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT.
 * IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY,
 * WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE
 * SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */

// The implementation is derived from https://github.com/patrobinson/gokini
//
// Copyright 2018 Patrick robinson.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
package dynamodb

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	chk "github.com/ODudek/go-kcl/clientlibrary/checkpoint"
)

type mockDynamoDB struct {
	client                    *dynamodb.Client
	tableExist                bool
	item                      map[string]types.AttributeValue
	conditionalExpression     string
	expressionAttributeValues map[string]types.AttributeValue
	updateInput               *dynamodb.UpdateItemInput
	// onWrite, if set, runs before a PutItem or UpdateItem is applied (and its
	// condition evaluated), to simulate a change made after the item was read.
	onWrite func()
	// evaluateConditions makes PutItem and UpdateItem evaluate their condition
	// against the stored item and fail like DynamoDB when it doesn't hold.
	// Only the forms the checkpointer uses are supported: "A = :v", "A <> :v",
	// "attribute_not_exists(A)", AND, OR and parentheses.
	evaluateConditions bool
}

func (m *mockDynamoDB) checkCondition(expr *string, values map[string]types.AttributeValue) error {
	if !m.evaluateConditions || expr == nil {
		return nil
	}
	ok, err := evalCondition(*expr, m.item, values)
	if err != nil {
		return err
	}
	if !ok {
		return &types.ConditionalCheckFailedException{Message: aws.String("The conditional request failed")}
	}
	return nil
}

var conditionTokenRE = regexp.MustCompile(`\(|\)|<>|=|[A-Za-z_:][A-Za-z0-9_]*`)

func evalCondition(expr string, item, values map[string]types.AttributeValue) (bool, error) {
	p := &conditionParser{tokens: conditionTokenRE.FindAllString(expr, -1), item: item, values: values}
	ok, err := p.or()
	if err == nil && p.pos != len(p.tokens) {
		err = fmt.Errorf("unexpected %q in condition %q", p.tokens[p.pos], expr)
	}
	return ok, err
}

type conditionParser struct {
	tokens       []string
	pos          int
	item, values map[string]types.AttributeValue
}

func (p *conditionParser) next() string {
	if p.pos >= len(p.tokens) {
		return ""
	}
	t := p.tokens[p.pos]
	p.pos++
	return t
}

func (p *conditionParser) peek() string {
	if p.pos >= len(p.tokens) {
		return ""
	}
	return p.tokens[p.pos]
}

func (p *conditionParser) or() (bool, error) {
	ok, err := p.and()
	for err == nil && strings.EqualFold(p.peek(), "OR") {
		p.next()
		var rhs bool
		rhs, err = p.and()
		ok = ok || rhs
	}
	return ok, err
}

func (p *conditionParser) and() (bool, error) {
	ok, err := p.term()
	for err == nil && strings.EqualFold(p.peek(), "AND") {
		p.next()
		var rhs bool
		rhs, err = p.term()
		ok = ok && rhs
	}
	return ok, err
}

func (p *conditionParser) term() (bool, error) {
	switch t := p.next(); {
	case t == "(":
		ok, err := p.or()
		if err == nil && p.next() != ")" {
			err = fmt.Errorf("missing )")
		}
		return ok, err
	case t == "attribute_not_exists":
		if p.next() != "(" {
			return false, fmt.Errorf("expected ( after attribute_not_exists")
		}
		name := p.next()
		if p.next() != ")" {
			return false, fmt.Errorf("expected ) after %s", name)
		}
		_, exists := p.item[name]
		return !exists, nil
	default:
		op, placeholder := p.next(), p.next()
		want, ok := p.values[placeholder].(*types.AttributeValueMemberS)
		if !ok || (op != "=" && op != "<>") {
			return false, fmt.Errorf("unsupported condition %s %s %s", t, op, placeholder)
		}
		got, exists := p.item[t].(*types.AttributeValueMemberS)
		equal := exists && got.Value == want.Value
		if op == "=" {
			return equal, nil
		}
		return exists && !equal, nil
	}
}

var placeholderRE = regexp.MustCompile(`:[A-Za-z0-9_]+`)

// validateExpressionValues rejects what DynamoDB rejects with a
// ValidationException: an empty (non-nil) ExpressionAttributeValues, a
// placeholder without a value, and a value no expression uses.
func validateExpressionValues(values map[string]types.AttributeValue, expressions ...*string) error {
	if values != nil && len(values) == 0 {
		return fmt.Errorf("ValidationException: ExpressionAttributeValues must not be empty")
	}
	used := map[string]bool{}
	for _, e := range expressions {
		for _, p := range placeholderRE.FindAllString(aws.ToString(e), -1) {
			used[p] = true
		}
	}
	var missing, unused []string
	for p := range used {
		if _, ok := values[p]; !ok {
			missing = append(missing, p)
		}
	}
	for p := range values {
		if !used[p] {
			unused = append(unused, p)
		}
	}
	sort.Strings(missing)
	sort.Strings(unused)
	if len(missing) > 0 || len(unused) > 0 {
		return fmt.Errorf("ValidationException: missing values %v, unused values %v", missing, unused)
	}
	return nil
}

func (m *mockDynamoDB) Scan(ctx context.Context, params *dynamodb.ScanInput, optFns ...func(*dynamodb.Options)) (*dynamodb.ScanOutput, error) {
	return &dynamodb.ScanOutput{}, nil
}

func (m *mockDynamoDB) DescribeTable(ctx context.Context, params *dynamodb.DescribeTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DescribeTableOutput, error) {
	if !m.tableExist {
		return &dynamodb.DescribeTableOutput{}, &types.ResourceNotFoundException{Message: aws.String("doesNotExist")}
	}

	return &dynamodb.DescribeTableOutput{Table: &types.TableDescription{TableStatus: types.TableStatusActive}}, nil
}

func (m *mockDynamoDB) CreateTable(ctx context.Context, params *dynamodb.CreateTableInput, optFns ...func(*dynamodb.Options)) (*dynamodb.CreateTableOutput, error) {
	m.tableExist = true
	return &dynamodb.CreateTableOutput{}, nil
}

func (m *mockDynamoDB) PutItem(ctx context.Context, params *dynamodb.PutItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	if err := validateExpressionValues(params.ExpressionAttributeValues, params.ConditionExpression); err != nil {
		return nil, err
	}
	if m.onWrite != nil {
		m.onWrite()
	}
	if err := m.checkCondition(params.ConditionExpression, params.ExpressionAttributeValues); err != nil {
		return nil, err
	}
	if m.evaluateConditions {
		// DynamoDB replaces the whole item.
		m.item = map[string]types.AttributeValue{}
	}
	item := params.Item

	if shardID, ok := item[chk.LeaseKeyKey]; ok {
		m.item[chk.LeaseKeyKey] = shardID
	}

	if owner, ok := item[chk.LeaseOwnerKey]; ok {
		m.item[chk.LeaseOwnerKey] = owner
	}

	if timeout, ok := item[chk.LeaseTimeoutKey]; ok {
		m.item[chk.LeaseTimeoutKey] = timeout
	}

	if checkpoint, ok := item[chk.SequenceNumberKey]; ok {
		m.item[chk.SequenceNumberKey] = checkpoint
	}

	if parent, ok := item[chk.ParentShardIdKey]; ok {
		m.item[chk.ParentShardIdKey] = parent
	}

	if claimRequest, ok := item[chk.ClaimRequestKey]; ok {
		m.item[chk.ClaimRequestKey] = claimRequest
	}

	if params.ConditionExpression != nil {
		m.conditionalExpression = *params.ConditionExpression
	}

	m.expressionAttributeValues = params.ExpressionAttributeValues

	return nil, nil
}

func (m *mockDynamoDB) GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{
		Item: m.item,
	}, nil
}

func (m *mockDynamoDB) UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	if err := validateExpressionValues(params.ExpressionAttributeValues, params.UpdateExpression, params.ConditionExpression); err != nil {
		return nil, err
	}
	if m.onWrite != nil {
		m.onWrite()
	}
	if err := m.checkCondition(params.ConditionExpression, params.ExpressionAttributeValues); err != nil {
		return nil, err
	}
	m.updateInput = params

	// Apply "REMOVE a, b SET c = :x, d = :y" (clauses in any order, keywords in
	// any case) to the stored item. Conditions are only evaluated with
	// evaluateConditions.
	tokens := strings.Fields(strings.ReplaceAll(aws.ToString(params.UpdateExpression), ",", " , "))
	mode := ""
	for i := 0; i < len(tokens); i++ {
		switch strings.ToUpper(tokens[i]) {
		case "REMOVE", "SET":
			mode = strings.ToUpper(tokens[i])
			continue
		case ",":
			continue
		}
		switch {
		case mode == "REMOVE":
			delete(m.item, tokens[i])
		case mode == "SET" && i+2 < len(tokens) && tokens[i+1] == "=":
			m.item[tokens[i]] = params.ExpressionAttributeValues[tokens[i+2]]
			i += 2
		}
	}

	return nil, nil
}

func (m *mockDynamoDB) DeleteItem(ctx context.Context, params *dynamodb.DeleteItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.DeleteItemOutput, error) {
	return &dynamodb.DeleteItemOutput{}, nil
}
