package cfg

import "fmt"

func isGroupsUnique(groups []int) bool {
	uniqueGrp := make(map[int]struct{}, len(groups))
	var exists struct{}
	for _, g := range groups {
		if _, isContains := uniqueGrp[g]; isContains {
			return false
		}
		uniqueGrp[g] = exists
	}
	return true
}

func VerifyGroupNumbers(groups []int, totalGroups int) ([]int, error) {
	if !isGroupsUnique(groups) {
		return nil, fmt.Errorf("groups numbers must be unique")
	}

	if len(groups) > totalGroups {
		return nil, fmt.Errorf("there are many groups")
	}

	for _, g := range groups {
		if g > totalGroups || g < 0 {
			return nil, fmt.Errorf("wrong group number")
		} else if g == 0 {
			return []int{0}, nil
		}
	}
	return groups, nil
}
